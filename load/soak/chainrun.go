package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// The chain of one run: line-service, feed-simulator, the harness's reader
// of the two topics and the Redis of the stand where the catalog is. The
// harness starts the two services, samples them, and at the end stops the
// feed and watches the line close, empty and agree with its catalog.
const (
	// lineStartTimeout is how long line-service may take to read its line
	// back from line.odds and answer its first /healthz. It is longer than
	// the budget on that time, so a restore that is too slow fails the
	// budget with a report instead of ending the run without one.
	lineStartTimeout = 30 * time.Second
	// closeWait is how long the markets have to close once the feed has
	// stopped: it publishes the results of every market it kept live, and
	// line-service closes them.
	closeWait = 30 * time.Second
	// emptyGrace is what the line is given on top of the time a closed
	// market stays in it, to write the tombstones and for both copies of the
	// line to read them.
	emptyGrace = 15 * time.Second
	// mismatchesShown is how many differences of the catalog the report
	// names; the budget is their number, which the report gives in full.
	mismatchesShown = 20
	// resultCorrectionDelay is how long after the first version of a result
	// feed-simulator publishes its correction, the value of .env.example.
	resultCorrectionDelay = 10 * time.Second
	// catalogSettleSyncs is how many syncs of the catalog a match must have
	// stood unchanged for before it is compared: the catalog follows the
	// line by up to one sync, so a match that has just changed is still on
	// its way into Redis.
	catalogSettleSyncs = 2
)

// chainRun is what the chain of a run is made of and what it came to.
type chainRun struct {
	line, feed *child
	lineLog    string
	feedLog    string
	// The URLs of the two services as the harness reads them.
	lineMetricsURL, feedMetricsURL string
	// bffMetricsURL is set once BFF runs, realtimeMetricsURL once
	// realtime-service does: from then on the samples of the chain read them
	// too.
	bffMetricsURL      string
	realtimeMetricsURL string
	// settlementMetricsURL is set once settlement-service runs,
	// playerMetricsURL once player-service does.
	settlementMetricsURL string
	// siteMetricsURL is /metrics of the site once it runs, and
	// readProxyMemory reads the memory of web-proxy beside it.
	siteMetricsURL   string
	readProxyMemory  func(context.Context) (float64, error)
	playerMetricsURL string
	// keycloak reads Keycloak's container once the players sign in.
	keycloak *keycloakWatch
	// programs are the names the footprints of the processes are read
	// under, the names of their programs.
	programs programNames
	// seed is the scenario of feed-simulator.
	seed uint64
	// started is when line-service was started, restore how long it took to
	// answer its first /healthz: the time it read its line back in.
	started time.Time
	restore time.Duration

	watch     *lineWatch
	stopWatch context.CancelFunc
	watchDone chan struct{}

	redis *standRedis
	// keysAtStart is how many keys Redis held beside the catalog when the
	// chain started, and keysAdded how many more it holds at the end, once
	// the line is empty: the names of the history the run wrote, which
	// outlive the line, and the few counters of BFF that still live
	// (DEC-100174). memoryAtStart is
	// used_memory then: the samples are judged by what the run added to
	// it, not by what earlier runs left, whose names live LINE_NAMES_TTL.
	keysAtStart   float64
	keysAdded     float64
	memoryAtStart float64
	// namesMissing counts the selections and the matches of the run whose
	// names BFF does not give at the end; -1 until they are asked for.
	namesMissing int
	// The waits at the end of a run: how long the markets have to close once
	// the feed has stopped, how long both copies of the line have to empty
	// after that, and how often the catalog is synced, which line-service
	// was told as well.
	closeWait        time.Duration
	emptyWait        time.Duration
	catalogSyncEvery time.Duration

	samples []chainSample
	// failed counts the samples that could not be taken, failures the
	// reasons the chain fails the run beyond its budgets.
	failed     int
	firstError string
	failures   []string

	// What the comparison of the catalog at the end found.
	mismatches []string
	settling   int
	// The records of the two topics, taken when the reading stopped.
	feedRecords  []feedRecord
	lineRecords  []lineRecord
	undecodable  int
	readUntil    time.Time
	recordsTaken bool
}

// startChain starts line-service, waits for it to read its line back, begins
// to read feed.odds and line.odds from their ends as they are now, and
// starts feed-simulator on a scenario of its own. The reader starts before
// the feed, so that the harness sees every message of the run.
//
// On an error nothing of the chain is left running.
func startChain(ctx context.Context, cfg config, p profile, client *http.Client, redis *standRedis, base string, logger *log.Logger) (started *chainRun, err error) {
	lineURL, err := localURL(cfg.LineAddr)
	if err != nil {
		return nil, err
	}
	feedURL, err := localURL(cfg.FeedAddr)
	if err != nil {
		return nil, err
	}
	c := &chainRun{
		programs:         programsOf(cfg),
		lineLog:          base + "-line.log",
		feedLog:          base + "-feed-simulator.log",
		lineMetricsURL:   lineURL + "/metrics",
		feedMetricsURL:   feedURL + "/metrics",
		seed:             rand.Uint64(),
		redis:            redis,
		closeWait:        closeWait,
		emptyWait:        cfg.LineRemoveAfter + emptyGrace,
		catalogSyncEvery: cfg.CatalogSyncEvery,
	}
	defer func() {
		if err != nil {
			c.halt()
		}
	}()

	c.namesMissing = -1
	startCtx, cancel := context.WithTimeout(ctx, hangAfter)
	c.keysAtStart, err = redis.keysBesideTheCatalog(startCtx)
	if err == nil {
		c.memoryAtStart, err = redis.usedMemory(startCtx)
	}
	cancel()
	if err != nil {
		return nil, err
	}
	c.started = time.Now()
	if c.line, err = startChild(c.lineLog, stopGrace, lineEnv(cfg), cfg.LinePath); err != nil {
		return nil, err
	}
	if err := waitReady(ctx, client, c.line, lineProcess, lineURL+"/healthz", lineStartTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, c.lineLog)
	}
	c.restore = time.Since(c.started)
	logger.Printf("line-service is up on %s after %s, its log is %s", cfg.LineAddr, c.restore.Round(time.Millisecond), c.lineLog)

	if p.watchesTheLine() {
		if c.watch, err = startLineWatch(ctx, cfg.KafkaBroker); err != nil {
			return nil, err
		}
		var watchCtx context.Context
		watchCtx, c.stopWatch = context.WithCancel(context.Background())
		c.watchDone = make(chan struct{})
		go func() {
			defer close(c.watchDone)
			c.watch.run(watchCtx)
		}()
	}

	if c.feed, err = startChild(c.feedLog, stopGrace, feedEnv(cfg, p, c.seed), cfg.FeedPath); err != nil {
		return nil, err
	}
	if err := waitReady(ctx, client, c.feed, feedProcess, feedURL+"/healthz", startTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, c.feedLog)
	}
	logger.Printf("feed-simulator is up on %s with the seed %d at %d updates/s, its log is %s", cfg.FeedAddr, c.seed, p.FeedRate, c.feedLog)
	return c, nil
}

// take reads the state of line-service, of feed-simulator and of the Redis
// of the stand, or counts the sample failed. A sample that failed is nil: as
// with the service, a series with a hole in it proves nothing, and the run
// fails.
func (c *chainRun) take(ctx context.Context, client *http.Client, loadStarted time.Time, logger *log.Logger) *chainSample {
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
	taken.Keycloak = c.keycloak.last()
	c.samples = append(c.samples, taken)
	return &c.samples[len(c.samples)-1]
}

// programNames are the names of the programs of the processes a sample of
// the chain reads, under which their footprints are read.
type programNames struct {
	line, feed, bff, realtime, settlement, player string
	// site is Node, which runs the server of the site.
	site string
}

func programsOf(cfg config) programNames {
	return programNames{
		line: filepath.Base(cfg.LinePath), feed: filepath.Base(cfg.FeedPath), bff: filepath.Base(cfg.BFFPath),
		realtime: filepath.Base(cfg.RealtimePath), settlement: filepath.Base(cfg.SettlementPath), player: filepath.Base(cfg.PlayerPath),
		site: filepath.Base(cfg.NodePath),
	}
}

func (c *chainRun) read(ctx context.Context, client *http.Client, at time.Duration) (chainSample, error) {
	now := time.Now()
	line, err := scrapeLine(ctx, client, c.lineMetricsURL)
	if err != nil {
		return chainSample{}, fmt.Errorf("line-service: %w", err)
	}
	line.FootprintBytes = processFootprints.of(c.programs.line)
	feed, err := scrapeFeed(ctx, client, c.feedMetricsURL)
	if err != nil {
		return chainSample{}, fmt.Errorf("feed-simulator: %w", err)
	}
	feed.FootprintBytes = processFootprints.of(c.programs.feed)
	memory, err := c.redis.usedMemory(ctx)
	if err != nil {
		return chainSample{}, err
	}
	var bff *bffScraped
	if c.bffMetricsURL != "" {
		scraped, err := scrapeBFF(ctx, client, c.bffMetricsURL)
		if err != nil {
			return chainSample{}, fmt.Errorf("bff: %w", err)
		}
		scraped.FootprintBytes = processFootprints.of(c.programs.bff)
		bff = &scraped
	}
	var realtime *realtimeScraped
	if c.realtimeMetricsURL != "" {
		scraped, err := scrapeRealtime(ctx, client, c.realtimeMetricsURL)
		if err != nil {
			return chainSample{}, fmt.Errorf("realtime-service: %w", err)
		}
		scraped.FootprintBytes = processFootprints.of(c.programs.realtime)
		realtime = &scraped
	}
	var settlement *settlementScraped
	if c.settlementMetricsURL != "" {
		scraped, err := scrapeSettlement(ctx, client, c.settlementMetricsURL)
		if err != nil {
			return chainSample{}, fmt.Errorf("settlement-service: %w", err)
		}
		scraped.FootprintBytes = processFootprints.of(c.programs.settlement)
		settlement = &scraped
	}
	var player *playerScraped
	if c.playerMetricsURL != "" {
		scraped, err := scrapePlayer(ctx, client, c.playerMetricsURL)
		if err != nil {
			return chainSample{}, fmt.Errorf("player-service: %w", err)
		}
		scraped.FootprintBytes = processFootprints.of(c.programs.player)
		player = &scraped
	}
	var site *siteScraped
	if c.siteMetricsURL != "" {
		scraped, err := scrapeSite(ctx, client, c.siteMetricsURL)
		if err != nil {
			return chainSample{}, fmt.Errorf("site: %w", err)
		}
		scraped.FootprintBytes = processFootprints.of(c.programs.site)
		if scraped.ProxyMemoryBytes, err = c.readProxyMemory(ctx); err != nil {
			return chainSample{}, fmt.Errorf("web-proxy: %w", err)
		}
		site = &scraped
	}
	return chainSample{
		Site:       site,
		Player:     player,
		BFF:        bff,
		Realtime:   realtime,
		Settlement: settlement,
		At:         at,
		Line:       line,
		// Before the first sync the gauge is zero, and the age is counted
		// from the start of line-service, so that a catalog that is never
		// synced grows as old as the run.
		CatalogAge:           reconcileAge(now, line.CatalogSynced, c.started),
		Feed:                 feed,
		RedisUsedMemoryBytes: memory,
	}, nil
}

// finish ends the chain of a run: feed-simulator stops and publishes the
// results of the markets it kept live, the line closes, the catalog in Redis
// is compared with it, and both copies of the line empty. Every step that
// does not happen is a failure of the run.
//
// wallet-service still runs here: its copy of the line has to empty too.
func (c *chainRun) finish(ctx context.Context, client *http.Client, serviceMetricsURL string, logger *log.Logger) {
	fail := func(format string, args ...any) {
		c.failures = append(c.failures, fmt.Sprintf(format, args...))
	}

	// The feed is asked to stop; the results of its live markets go out in
	// its shutdown.
	c.feed.halt()
	if code := c.feed.exitCode(); code != 0 {
		fail("feed-simulator did not stop cleanly within %s: %s; its log is %s", stopGrace, c.feed.ending(), c.feedLog)
	}
	logger.Print("feed-simulator has stopped; the markets it kept live are waited for")

	if err := c.watch.waitForTheMarketsToClose(ctx, c.closeWait); err != nil {
		if errors.Is(err, errInterrupted) {
			return
		}
		fail("%s", err)
		return
	}
	// The catalog follows the line by one sync; the line has just stopped
	// changing, so the sync that carries the last of it is waited for.
	if !sleep(ctx, catalogSettleSyncs*c.catalogSyncEvery) {
		return
	}
	c.compare(ctx, logger)

	// The tombstones of the closed markets are what bounds the memory of the
	// line: both copies have to come back to nothing.
	if err := c.emptied(ctx, client, serviceMetricsURL); err != nil {
		if errors.Is(err, errInterrupted) {
			return
		}
		fail("the line did not empty: %s", err)
		return
	}
	logger.Print("every copy of the line is empty: the tombstones of the closed markets bound them")

	// The names of the history stay after the line: what the run left in
	// Redis is judged by its budget.
	keysCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	keys, err := c.redis.keysBesideTheCatalog(keysCtx)
	if err != nil {
		fail("the keys of Redis at the end could not be read: %v", err)
		return
	}
	c.keysAdded = keys - c.keysAtStart
	logger.Printf("Redis holds %s keys more than at the start: the names of the history of the run", number(c.keysAdded))
}

// compare reads the catalog of matches from Redis and compares it with the
// line the harness has read. A match the harness has just read a message
// about is left out and counted: the sync that carries it may still be to
// come.
func (c *chainRun) compare(ctx context.Context, logger *log.Logger) {
	readCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	inRedis, err := c.redis.catalog(readCtx)
	if err != nil {
		c.failures = append(c.failures, fmt.Sprintf("the catalog of matches could not be read: %v", err))
		return
	}
	wanted, settling := c.watch.catalogOfTheLine(time.Now(), catalogSettleSyncs*c.catalogSyncEvery)
	c.mismatches, c.settling = compareCatalogs(wanted, settled(inRedis, settling)), len(settling)
	logger.Printf("the catalog of matches holds %d matches, the line %d; %d mismatches, %d matches still settling",
		len(inRedis), len(wanted), len(c.mismatches), c.settling)
}

// emptied returns once line-service, wallet-service and, when it runs,
// realtime-service all report no selection in their copy of the line.
func (c *chainRun) emptied(ctx context.Context, client *http.Client, serviceMetricsURL string) error {
	var ofLine, ofService, ofRealtime float64
	var readErr error
	err := until(ctx, c.emptyWait, func() bool {
		readCtx, cancel := context.WithTimeout(ctx, hangAfter)
		defer cancel()
		line, err := scrapeLine(readCtx, client, c.lineMetricsURL)
		if err != nil {
			readErr = err
			return false
		}
		service, err := scrape(readCtx, client, serviceMetricsURL)
		if err != nil {
			readErr = err
			return false
		}
		ofRealtime = 0
		if c.realtimeMetricsURL != "" {
			realtime, err := scrapeRealtime(readCtx, client, c.realtimeMetricsURL)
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
			number(ofLine), number(ofService), number(ofRealtime), c.emptyWait)
	})
	return err
}

// halt stops what the chain started: the feed if it still runs, the reader
// of the two topics and line-service. It may be called more than once, and
// skips what was never started.
func (c *chainRun) halt() {
	if c.feed != nil {
		c.feed.halt()
	}
	if c.stopWatch != nil {
		c.stopWatch()
		<-c.watchDone
		c.stopWatch = nil
	}
	if c.watch != nil && !c.recordsTaken {
		c.feedRecords, c.lineRecords, c.undecodable = c.watch.records()
		c.readUntil, c.recordsTaken = time.Now(), true
		c.watch.stop()
	}
	if c.line != nil {
		c.line.halt()
		if code := c.line.exitCode(); code != 0 {
			c.failures = append(c.failures,
				fmt.Sprintf("line-service did not stop cleanly within %s: %s; its log is %s", stopGrace, c.line.ending(), c.lineLog))
		}
		c.line = nil
	}
}

// measured is what the chain of the run came to, in the numbers of its
// budgets. It is called once the chain has stopped: the records of the two
// topics are all in then. restoreOfTheService is how long wallet-service
// took to open to bets.
func (c *chainRun) measured(p profile, load window, restoreOfTheService time.Duration) *chainOutcome {
	measured := measureChain(c.feedRecords, c.lineRecords, load, p.FeedRate, c.readUntil)
	if c.undecodable > 0 && measured.FirstProblem == "" {
		measured.FirstProblem = fmt.Sprintf("%d messages of %s and %s that are no event", c.undecodable, feedTopic, lineTopic)
	}
	ofTheRun := selectionsOfTheRun(c.lineRecords)
	return &chainOutcome{
		Seed:          c.seed,
		chainMeasured: measured,
		RestoreS: map[string]float64{
			lineProcess:   c.restore.Seconds(),
			walletProcess: restoreOfTheService.Seconds(),
		},
		CatalogMismatches:         len(c.mismatches),
		CatalogSettling:           c.settling,
		RedisUsedMemoryAtStartMiB: c.memoryAtStart / bytesInMiB,
		RedisKeysAdded:            c.keysAdded,
		LineNamesKeysEnd:          c.keysAdded - float64(ofTheRun.Selections+ofTheRun.Matches),
		LineSelections:            ofTheRun,
		LineNamesMissing:          c.namesMissing,
		// A catalog that is far from the line would fill the report with one
		// line a market: the budget is the count, and a few lines are enough
		// to see what went wrong.
		Mismatches: c.mismatches[:min(len(c.mismatches), mismatchesShown)],
	}
}

// sleep waits for the given time; it returns false when ctx ended first.
func sleep(ctx context.Context, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// lineEnv is the environment of line-service: that of the harness without
// any connection string and without the password of the harness's own user
// of Redis, with the variables of the service set. Of two values for one
// variable the later wins.
func lineEnv(cfg config) []string {
	return append(withoutVariables(os.Environ(), secretVariables...),
		"LINE_HTTP_ADDR="+cfg.LineAddr,
		"LINE_KAFKA_BROKERS="+cfg.KafkaBroker,
		"LINE_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"LINE_REMOVE_AFTER="+cfg.LineRemoveAfter.String(),
		"LINE_CATALOG_SYNC_INTERVAL="+cfg.CatalogSyncEvery.String(),
		lineNamesTTLVariable+"="+cfg.LineNamesTTL,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		lineRedisPasswordVariable+"="+cfg.LineRedisPassword,
	)
}

// feedEnv is the environment of feed-simulator: that of the harness without
// any connection string and without either password of Redis, which it has
// no use for, and with the scenario of this run and its share of corrected
// results.
func feedEnv(cfg config, p profile, seed uint64) []string {
	return append(withoutVariables(os.Environ(), secretVariables...),
		"FEED_HTTP_ADDR="+cfg.FeedAddr,
		"FEED_KAFKA_BROKERS="+cfg.KafkaBroker,
		"FEED_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		"FEED_SEED="+strconv.FormatUint(seed, 10),
		"FEED_RATE="+strconv.Itoa(p.FeedRate),
		"FEED_RESULT_CORRECTION_SHARE="+strconv.FormatFloat(p.ResultCorrectionShare, 'f', -1, 64),
		"FEED_RESULT_CORRECTION_DELAY="+resultCorrectionDelay.String(),
		"FEED_EVENT_LIFETIME="+eventLifetime(p).String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
	)
}

// defaultEventLifetime is FEED_EVENT_LIFETIME of feed-simulator, which a
// profile without event_lifetime runs with.
const defaultEventLifetime = 120 * time.Second

func eventLifetime(p profile) time.Duration {
	if p.EventLifetime > 0 {
		return time.Duration(p.EventLifetime)
	}
	return defaultEventLifetime
}
