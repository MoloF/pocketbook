package chain

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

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

// Run is one run's feed chain and what it came to: line-service,
// feed-simulator, the harness's reader of their two topics, and the stand's
// Redis, which holds the catalog. The harness starts the two services,
// samples them with every process registered by a Sample method, and at the
// end stops the feed and watches the line close, empty and agree with its
// catalog.
type Run struct {
	line, feed     *Child
	lineLog        string
	feedLog        string
	lineMetricsURL string
	feedMetricsURL string
	// The other processes' /metrics, empty until a Sample method registers
	// them; readProxyMemory reads web-proxy's memory beside the site.
	bffMetricsURL        string
	realtimeMetricsURL   string
	settlementMetricsURL string
	playerMetricsURL     string
	siteMetricsURL       string
	readProxyMemory      func(context.Context) (float64, error)
	keycloak             *measure.KeycloakWatch
	// programs are the program names the processes' footprints are read
	// under.
	programs programNames
	seed     uint64
	// started is when line-service was started, restore how long it took to
	// answer its first /healthz: the time it read its line back in.
	started time.Time
	restore time.Duration

	watch     *measure.LineWatch
	stopWatch context.CancelFunc
	watchDone chan struct{}

	redis *measure.Redis
	// keysAtStart is how many keys Redis held beside the catalog when the
	// chain started, and keysAdded how many more it holds at the end, once
	// the line is empty: the run's history names, which outlive the line,
	// and the few BFF counters still alive. memoryAtStart is used_memory
	// then: the samples are judged by what the run added, not by what
	// earlier runs left, whose names live LINE_NAMES_TTL.
	keysAtStart   float64
	keysAdded     float64
	memoryAtStart float64
	// broker is the stand's Kafka. kafkaAtStart is what its log held when
	// the chain started, kafkaGrowth how it had changed once every service
	// had stopped; each is nil when the broker could not be asked, and notes
	// say why.
	broker       string
	kafkaAtStart *measure.KafkaLog
	kafkaGrowth  *measure.KafkaLogGrowth
	notes        []string
	// namesMissing counts the run's selections and matches whose names BFF
	// does not give at the end; -1 until they are asked for.
	namesMissing int
	// The end-of-run waits: how long the markets have to close once the
	// feed has stopped, how long both line copies have to empty after that,
	// and how often the catalog is synced, as line-service was told.
	closeWait        time.Duration
	emptyWait        time.Duration
	catalogSyncEvery time.Duration

	samples []measure.ChainSample
	// failed counts the samples that could not be taken, firstError names
	// the first; failures fail the run beyond its budgets.
	failed     int
	firstError string
	failures   []string

	// What the catalog comparison at the end found.
	mismatches []string
	settling   int
	// The chain's records, taken when the reading stopped.
	feedRecords   []measure.FeedRecord
	resultRecords []measure.ResultRecord
	lineRecords   []measure.LineRecord
	undecodable   int
	readUntil     time.Time
	recordsTaken  bool
}

// Start starts line-service, waits for it to read its line back, begins
// to read feed.odds and line.odds from their ends as they are now, and
// starts feed-simulator on a scenario of its own. The reader starts before
// the feed, so that the harness sees every message of the run.
//
// On an error nothing of the chain is left running.
func Start(ctx context.Context, cfg Config, p profile.Profile, client *http.Client, redis *measure.Redis,
	base string, logger *log.Logger,
) (started *Run, err error) {
	lineURL, err := LocalURL(cfg.LineAddr)
	if err != nil {
		return nil, err
	}
	feedURL, err := LocalURL(cfg.FeedAddr)
	if err != nil {
		return nil, err
	}
	c := &Run{
		programs:         programsOf(cfg),
		lineLog:          base + "-line.log",
		feedLog:          base + "-feed-simulator.log",
		lineMetricsURL:   lineURL + "/metrics",
		feedMetricsURL:   feedURL + "/metrics",
		seed:             rand.Uint64(),
		redis:            redis,
		broker:           cfg.KafkaBroker,
		closeWait:        closeWait,
		emptyWait:        cfg.LineRemoveAfter + emptyGrace,
		catalogSyncEvery: cfg.CatalogSyncEvery,
	}
	defer func() {
		if err != nil {
			c.Halt()
		}
	}()

	c.namesMissing = -1
	startCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	c.keysAtStart, err = redis.KeysBesideTheCatalog(startCtx)
	if err == nil {
		c.memoryAtStart, err = redis.UsedMemory(startCtx)
	}
	cancel()
	if err != nil {
		return nil, err
	}
	// A demo runs until it is interrupted and has no end to compare with.
	if !p.Demo {
		c.kafkaAtStart = c.readKafkaLog(ctx, "at the start")
	}
	c.started = time.Now()
	if c.line, err = StartChild(c.lineLog, StopGrace, cfg.OwnGroups, LineEnv(cfg), cfg.LinePath); err != nil {
		return nil, err
	}
	if err := WaitReady(ctx, client, c.line, measure.LineProcess, lineURL+"/healthz", lineStartTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, c.lineLog)
	}
	c.restore = time.Since(c.started)
	logger.Printf("line-service is up on %s after %s, its log is %s", cfg.LineAddr, c.restore.Round(time.Millisecond), c.lineLog)

	if p.WatchesTheLine() {
		if c.watch, err = measure.StartLineWatch(ctx, cfg.KafkaBroker); err != nil {
			return nil, err
		}
		var watchCtx context.Context
		watchCtx, c.stopWatch = context.WithCancel(context.Background())
		c.watchDone = make(chan struct{})
		go func() {
			defer close(c.watchDone)
			c.watch.Run(watchCtx)
		}()
	}

	if c.feed, err = StartChild(c.feedLog, StopGrace, cfg.OwnGroups, FeedEnv(cfg, p, c.seed), cfg.FeedPath); err != nil {
		return nil, err
	}
	if err := WaitReady(ctx, client, c.feed, measure.FeedProcess, feedURL+"/healthz", StartTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, c.feedLog)
	}
	logger.Printf("feed-simulator is up on %s with the seed %d at %d updates/s, its log is %s", cfg.FeedAddr, c.seed, p.FeedRate, c.feedLog)
	return c, nil
}

// Halt stops what the chain started: the feed if it still runs, the reader
// of the two topics and line-service. It may be called more than once, and
// skips what was never started.
func (c *Run) Halt() {
	if c.feed != nil {
		c.feed.Halt()
	}
	if c.stopWatch != nil {
		c.stopWatch()
		<-c.watchDone
		c.stopWatch = nil
	}
	if c.watch != nil && !c.recordsTaken {
		c.feedRecords, c.lineRecords, c.undecodable = c.watch.Records()
		c.resultRecords = c.watch.ResultsSoFar()
		c.readUntil, c.recordsTaken = time.Now(), true
		c.watch.Stop()
	}
	if c.line != nil {
		c.line.Halt()
		if code := c.line.ExitCode(); code != 0 {
			c.failures = append(c.failures,
				fmt.Sprintf("line-service did not stop cleanly within %s: %s; its log is %s", StopGrace, c.line.Ending(), c.lineLog))
		}
		c.line = nil
	}
}

// Measured is what the chain of the run came to, in the numbers of its
// budgets. It is called once the chain has stopped: the records of the two
// topics are all in then. restoreOfTheService is how long wallet-service
// took to open to bets.
func (c *Run) Measured(p profile.Profile, load measure.Window, restoreOfTheService time.Duration) *measure.ChainOutcome {
	measured := measure.Chain(c.feedRecords, c.resultRecords, c.lineRecords, load, p.FeedRate, c.readUntil)
	if c.undecodable > 0 && measured.FirstProblem == "" {
		measured.FirstProblem = fmt.Sprintf("%d messages of %s and %s that are no event", c.undecodable, measure.FeedTopic, measure.LineTopic)
	}
	ofTheRun := measure.SelectionsOfTheRun(c.lineRecords)
	return &measure.ChainOutcome{
		Seed:          c.seed,
		ChainMeasured: measured,
		RestoreS: map[string]float64{
			measure.LineProcess:   c.restore.Seconds(),
			measure.WalletProcess: restoreOfTheService.Seconds(),
		},
		CatalogMismatches:         len(c.mismatches),
		CatalogSettling:           c.settling,
		RedisUsedMemoryAtStartMiB: c.memoryAtStart / measure.MiB,
		KafkaLog:                  c.kafkaGrowth,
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

// LineEnv is the environment of line-service: the harness's own without any
// connection string and without the password of the harness's own Redis
// user, and with the service's variables set. Of two values for one variable
// the later wins.
func LineEnv(cfg Config) []string {
	return append(WithoutVariables(os.Environ(), SecretVariables...),
		"LINE_HTTP_ADDR="+cfg.LineAddr,
		"LINE_KAFKA_BROKERS="+cfg.KafkaBroker,
		"LINE_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"LINE_REMOVE_AFTER="+cfg.LineRemoveAfter.String(),
		"LINE_CATALOG_SYNC_INTERVAL="+cfg.CatalogSyncEvery.String(),
		LineNamesTTLVariable+"="+cfg.LineNamesTTL,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		LineRedisPasswordVariable+"="+cfg.LineRedisPassword,
	)
}

// FeedEnv is the environment of feed-simulator: the harness's own without
// any connection string and without either Redis password, which it has no
// use for, and with this run's scenario and its share of corrected results.
func FeedEnv(cfg Config, p profile.Profile, seed uint64) []string {
	return append(WithoutVariables(os.Environ(), SecretVariables...),
		"FEED_HTTP_ADDR="+cfg.FeedAddr,
		"FEED_KAFKA_BROKERS="+cfg.KafkaBroker,
		"FEED_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"FEED_SEED="+strconv.FormatUint(seed, 10),
		"FEED_RATE="+strconv.Itoa(p.FeedRate),
		"FEED_RESULT_CORRECTION_SHARE="+strconv.FormatFloat(p.ResultCorrectionShare, 'f', -1, 64),
		"FEED_RESULT_CORRECTION_DELAY="+resultCorrectionDelay.String(),
		"FEED_EVENT_LIFETIME="+p.MatchLifetime().String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
	)
}
