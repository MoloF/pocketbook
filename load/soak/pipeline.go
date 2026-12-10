package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// The pipeline: the way of an event from the transaction that writes it to
// the transaction that processes it. No service writes or reads an event
// yet, so the harness is both ends, the way a service will be:
//
//	writers -> outbox table -> relay -> Kafka topic -> consumer -> inbox
//
// The writers put events into the outbox of the stand, each in a transaction
// of its own. A relay of package outbox moves them to a topic the harness
// creates, and a consumer of package kafkax hands them to a handler that
// starts with the inbox. The relay and the consumer run with the defaults
// of their packages.
//
// The harness follows every event from its write to its effect (tally.go)
// and tells, when the load is over, whether an event was lost, processed
// twice or processed out of the order of its key. A few times a run it has
// the relay send a batch twice, so that the inbox has repeated deliveries to
// drop: a run in which every event arrives once would say nothing of
// duplicates.

const (
	// pipelineTopic is the topic of the pipeline. It is not a topic of the
	// stand (deploy/compose/kafka/topics.sh): the harness creates it, with
	// as many partitions as the topics of the stand have.
	pipelineTopic      = "load.soak"
	pipelinePartitions = 12
	// pipelineConsumer is the consumer group of the pipeline, and the name
	// its inbox keeps the processed events under. It is the same in every
	// run: a run goes on from the offsets the run before it committed, and
	// does not read the topic again from its start.
	pipelineConsumer = "load-soak"
	// pipelineKeys is how many keys the events are spread over.
	pipelineKeys = 100
	// pipelineSeries is how many events in a row go to one key before the
	// next key has its turn. Neighbours of a key are then written within a
	// few hundredths of a second and travel in one batch of the relay and
	// one fetch of the consumer: an event that overtakes its neighbour
	// there is what the budget of order violations is for. With one event a
	// key at a time, two events of a key would be a second apart, and
	// nothing in the pipeline could bring them out of order.
	pipelineSeries = 5
	// pipelineWriters is how many events are written at once. When all the
	// writers are busy an event that is due is not written, and the run
	// then misses its rate budget, as with the operations of the ledger.
	pipelineWriters = 8
	// pipelinePoolSize is the size of the pool the writers, the relay and
	// the handlers of the consumer share.
	pipelinePoolSize = 32
	// maxPipelineRate is the highest rate of events a profile may ask for.
	maxPipelineRate = 5000
	// pipelineRepeats is how many times in a run the relay is told that a
	// batch it has sent failed, evenly over the run: once a minute in a
	// soak.
	pipelineRepeats = 4
	// pipelineDrain is how long the pipeline has, after the last event is
	// written, to bring every event to its handler. An event that has had
	// no effect by then is lost.
	pipelineDrain = 30 * time.Second
	// drainPoll is how often the harness looks whether every event has had
	// its effect.
	drainPoll = 50 * time.Millisecond
	// topicPoll is how often the broker is asked whether the topic is ready.
	topicPoll = 10 * time.Millisecond
)

// pipelineEvent is the event the pipeline carries: an envelope that is its
// own event, the smallest message the outbox takes. The harness then needs
// the contract of no domain.
type pipelineEvent struct{ *commonv1.Envelope }

func (e pipelineEvent) GetEnvelope() *commonv1.Envelope { return e.Envelope }

// keyOf is the key of the event handed out as number handed, from zero: the
// keys take their turns, pipelineSeries events at a time.
func keyOf(handed int) int {
	return handed / pipelineSeries % pipelineKeys
}

// errRepeated is what the relay is told about a batch that Kafka has taken
// and that the harness wants sent again.
var errRepeated = errors.New("the load harness reports this batch as failed, so that the relay sends it again")

// repeating is the producer the relay of the pipeline sends with: the
// producer of package kafkax, except that a few times a run it tells the
// relay that a batch failed after Kafka has confirmed all of it. That is
// what a relay sees when it dies, or loses the answer of the broker, between
// the send and the mark. The relay sends the batch again, the consumer gets
// every event of it a second time, and the inbox has to drop the copies.
type repeating struct {
	kafka outbox.Producer
	// every is the time between two repeats, and limit how many there are
	// in a run. Without the limit the batch that carries the last events
	// of a run, sent one share of the run after the last repeat, would be
	// one more.
	every time.Duration
	limit int

	// mu guards the fields below.
	mu sync.Mutex
	// next is when the next batch is repeated.
	next time.Time
	// spare is set by a repeat and lets the send after it through whatever
	// the clock says: the relay sends the head of the repeated batch again,
	// and it has to get past it.
	spare bool
	// repeated counts the batches repeated so far.
	repeated int
}

func (p *repeating) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	confirmed, err := p.kafka.Send(ctx, messages)
	if err != nil || confirmed == 0 {
		return confirmed, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.spare {
		p.spare = false
		return confirmed, nil
	}
	if p.repeated >= p.limit || time.Now().Before(p.next) {
		return confirmed, nil
	}
	p.next = time.Now().Add(p.every)
	p.spare = true
	p.repeated++
	return 0, errRepeated
}

func (p *repeating) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.repeated
}

// pipelineConfig is what the pipeline is started with.
type pipelineConfig struct {
	// DSN is the connection string of wallet-service on the stand: the
	// tables of the outbox and of the inbox are in its schema.
	DSN string
	// Broker is the address of the Kafka of the stand.
	Broker string
	// Length is how long the events will be written for: the batches that
	// are sent twice are spread over that time.
	Length time.Duration
	// LogPath is the file the relay, the consumer and the watchdog write
	// their log to.
	LogPath string
	// DumpDir is the directory the watchdog writes a goroutine dump to.
	DumpDir string
}

// pipeline is the relay and the consumer of one run, and what the run knows
// of its events.
type pipeline struct {
	pool     *pgxpool.Pool
	producer *kafkax.Producer
	repeats  *repeating
	inbox    *inbox.Inbox
	// registry holds the metrics of the relay, of the consumer and of the
	// watchdog, and those of the process of the harness. A sample reads
	// them the way a scrape of a service would.
	registry *prometheus.Registry
	logFile  *os.File
	// started is the moment the times of the events are counted from.
	started time.Time

	// cancel stops the relay and the consumer. consumerDone is closed when
	// the consumer has returned, with consumerErr set before that.
	cancel       context.CancelFunc
	relayDone    chan struct{}
	consumerDone chan struct{}
	consumerErr  error

	// keyLocks has one lock a key. A writer holds the lock of the key from
	// before it numbers the event until its transaction has committed. That
	// is the contract of package outbox, with a lock in memory where a
	// service has a row lock: the transactions that write the events of one
	// key run one after another, so the order the relay sends them in is
	// the order of their numbers.
	keyLocks [pipelineKeys]sync.Mutex

	// events follows every event from its write to its effect.
	events *tally
}

// startPipeline checks that the tables and the topic are there, starts the
// relay and the consumer and returns once the consumer holds every partition
// of the topic: an event written from then on finds its whole way ready.
//
// On an error nothing is left running.
func startPipeline(ctx context.Context, cfg pipelineConfig) (line *pipeline, err error) {
	line = &pipeline{started: time.Now(), events: newTally()}
	defer func() {
		if err != nil {
			line.stop()
			line = nil
		}
	}()

	if line.pool, err = openPool(ctx, cfg.DSN, pipelinePoolSize); err != nil {
		return line, err
	}
	// A service that uses the two packages makes the same two checks before
	// it starts.
	checkCtx, cancelCheck := context.WithTimeout(ctx, hangAfter)
	defer cancelCheck()
	if err = outbox.Check(checkCtx, line.pool); err != nil {
		return line, err
	}
	if err = inbox.Check(checkCtx, line.pool); err != nil {
		return line, err
	}
	partitions, err := ensureTopic(ctx, cfg.Broker)
	if err != nil {
		return line, err
	}

	if line.logFile, err = os.Create(cfg.LogPath); err != nil {
		return line, fmt.Errorf("create the log of the pipeline: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(line.logFile, nil))
	watchdogConfig := obs.DefaultWatchdogConfig()
	watchdogConfig.DumpDir = cfg.DumpDir
	watchdog, err := obs.NewWatchdog(logger, watchdogConfig)
	if err != nil {
		return line, err
	}

	if line.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: []string{cfg.Broker}}); err != nil {
		return line, err
	}
	// The first repeat comes one share of the run after the start, the last
	// one a share before its end.
	every := cfg.Length / (pipelineRepeats + 1)
	line.repeats = &repeating{kafka: line.producer, every: every, limit: pipelineRepeats, next: time.Now().Add(every)}
	relay, err := outbox.NewRelay(outbox.DefaultRelayConfig(), line.pool, line.repeats, logger, watchdog)
	if err != nil {
		return line, err
	}

	if line.inbox, err = inbox.New(pipelineConsumer); err != nil {
		return line, err
	}
	consumerConfig := kafkax.DefaultConsumerConfig()
	consumerConfig.Brokers = []string{cfg.Broker}
	consumerConfig.Group = pipelineConsumer
	consumerConfig.Topics = []string{pipelineTopic}
	// One token a partition; a partition that is assigned again after a
	// rebalance finds the channel full and adds none.
	assigned := make(chan struct{}, partitions)
	consumerConfig.Signals.Assigned = func(string, int32) {
		select {
		case assigned <- struct{}{}:
		default:
		}
	}
	consumer, err := kafkax.NewConsumer(consumerConfig, logger, watchdog)
	if err != nil {
		return line, err
	}
	if err = kafkax.Handle(consumer, line.handle); err != nil {
		return line, err
	}

	line.registry = prometheus.NewRegistry()
	for _, collector := range slices.Concat(
		relay.Collectors(), consumer.Collectors(), watchdog.Collectors(),
		[]prometheus.Collector{collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})},
	) {
		if err = line.registry.Register(collector); err != nil {
			return line, fmt.Errorf("register the metrics of the pipeline: %w", err)
		}
	}

	// Not the context of the run: the relay and the consumer go on after an
	// interrupt until stop tells them, so that they stop in their order.
	runCtx, cancel := context.WithCancel(context.Background())
	line.cancel = cancel
	line.relayDone = make(chan struct{})
	go func() {
		defer close(line.relayDone)
		relay.Run(runCtx)
	}()
	line.consumerDone = make(chan struct{})
	go func() {
		defer close(line.consumerDone)
		line.consumerErr = consumer.Run(runCtx)
	}()

	limit := time.NewTimer(startTimeout)
	defer limit.Stop()
	for held := 0; held < partitions; held++ {
		select {
		case <-assigned:
		case <-line.consumerDone:
			return line, fmt.Errorf("the consumer of the pipeline did not start: %w", line.consumerErr)
		case <-limit.C:
			return line, fmt.Errorf("the consumer of the pipeline holds %d of the %d partitions of %s after %s: "+
				"a consumer of an earlier run that was killed keeps its place in the group %s for up to a minute, try again then",
				held, partitions, pipelineTopic, startTimeout, pipelineConsumer)
		case <-ctx.Done():
			return line, errors.New("interrupted while the pipeline was starting")
		}
	}
	return line, nil
}

// ensureTopic creates the topic of the pipeline unless it is there, waits
// until every partition of it has a leader and returns the number of its
// partitions. The broker of the stand creates no topic by itself.
func ensureTopic(ctx context.Context, broker string) (partitions int, err error) {
	// A broker that is away must cost the harness this long and no more.
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()

	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return 0, fmt.Errorf("the Kafka client of the pipeline: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	// One replica: the stand is one broker.
	_, err = admin.CreateTopic(ctx, pipelinePartitions, 1, nil, pipelineTopic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return 0, fmt.Errorf("the Kafka of the stand did not create the topic %s (is the stand up?): %w", pipelineTopic, err)
	}

	// A topic exists a moment before its partitions have leaders, and a
	// client that asks in that moment is told to come back later.
	for {
		topics, err := admin.ListTopics(ctx, pipelineTopic)
		if err == nil && hasLeaders(topics[pipelineTopic]) {
			return len(topics[pipelineTopic].Partitions), nil
		}
		select {
		case <-time.After(topicPoll):
		case <-ctx.Done():
			if err == nil {
				err = errors.New("the broker lists it with partitions that have no leader")
			}
			return 0, fmt.Errorf("the topic %s is not ready after %s: %w", pipelineTopic, hangAfter, err)
		}
	}
}

// hasLeaders tells whether the broker serves every partition of the topic.
func hasLeaders(topic kadm.TopicDetail) bool {
	if topic.Err != nil || len(topic.Partitions) == 0 {
		return false
	}
	for _, partition := range topic.Partitions {
		if partition.Err != nil || partition.Leader < 0 {
			return false
		}
	}
	return true
}

// write hands the writers rate events a second for the given time and
// returns once the last of them is written. A cancelled ctx ends it early.
func (p *pipeline) write(ctx context.Context, rate int, length time.Duration) {
	// Unbuffered, like the jobs of the ledger load: an event is handed to a
	// writer that is free now, or not at all.
	keys := make(chan int)
	var writers sync.WaitGroup
	for range pipelineWriters {
		writers.Go(func() {
			for key := range keys {
				p.writeEvent(ctx, key)
			}
		})
	}
	defer func() {
		close(keys)
		writers.Wait()
	}()

	// A ticker is not asked for less than a millisecond: above a thousand
	// events a second one tick hands out several.
	ticker := time.NewTicker(max(time.Second/time.Duration(rate), time.Millisecond))
	defer ticker.Stop()
	end := time.NewTimer(length)
	defer end.Stop()

	started := time.Now()
	handed := 0
	for {
		select {
		case now := <-ticker.C:
			// By the clock, not by the count of the ticks, as in the ledger
			// load: every event that is due by now is handed out.
			for due := int(now.Sub(started) * time.Duration(rate) / time.Second); handed < due; handed++ {
				select {
				case keys <- keyOf(handed):
				default:
					p.events.drop()
				}
			}
		case <-end.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

// writeEvent writes the next event of the key into the outbox, in a
// transaction of its own.
func (p *pipeline) writeEvent(ctx context.Context, key int) {
	p.keyLocks[key].Lock()
	defer p.keyLocks[key].Unlock()

	id, number, err := p.events.begin(key)
	if err != nil {
		// No id, no event: nothing was noted as on its way.
		return
	}

	// A write that waits longer than a request may is a hang, and is cut
	// off: it ends as an error.
	opCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()

	event := pipelineEvent{&commonv1.Envelope{
		EventId: id.String(),
		// The number of the event among the events of its key.
		EntityVersion: int64(number),
		BrandId:       p.events.brand,
		OccurredAt:    timestamppb.Now(),
	}}
	err = pgx.BeginFunc(opCtx, p.pool, func(tx pgx.Tx) error {
		return outbox.Add(opCtx, tx, outbox.Event{Topic: pipelineTopic, Key: "key-" + strconv.Itoa(key), Message: event})
	})
	committed := time.Since(p.started)

	switch {
	case err == nil:
		p.events.wrote(id, key, number, committed)
	case ctx.Err() != nil:
		// An interrupted run is not judged, and what the interrupt did to
		// its last writes is not counted.
	default:
		p.events.failed(id, err)
	}
}

// handle is the handler of the consumer, written as the handler of a service
// is: one transaction that starts with the inbox. The work it does on a new
// event is to tell the tally, once its transaction has committed.
func (p *pipeline) handle(ctx context.Context, envelope *commonv1.Envelope) error {
	id, err := uuid.Parse(envelope.GetEventId())
	if err != nil {
		// The same bytes will not have an event_id next time either.
		return kafkax.Permanent(fmt.Errorf("the event_id of the event is not a UUID: %w", err))
	}

	first := false
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		var err error
		first, err = p.inbox.Record(ctx, tx, id)
		return err
	})
	if err != nil {
		// The consumer calls the handler again. If the commit went through
		// and only its answer was lost, the inbox will say then that the
		// event is not new, and the tally takes that delivery for the
		// effect.
		return err
	}
	p.events.handled(id, envelope.GetBrandId(), first, time.Since(p.started))
	return nil
}

// drain waits until the pipeline has nothing left to do, at the most for
// limit: every event that was written has had its effect, and the relay has
// marked every event sent. It does not say whether that happened: the
// verdict and the last sample do. A cancelled ctx ends the wait with its
// error.
//
// The two do not end together. A batch the relay was told to send again is
// in Kafka, and processed, while the relay still pauses before it sends and
// marks it; a relay stopped then would leave the events in the outbox for
// the next run to send.
func (p *pipeline) drain(ctx context.Context, limit time.Duration) error {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	poll := time.NewTicker(drainPoll)
	defer poll.Stop()

	for {
		if p.events.onTheWay() == 0 {
			// A sample that fails is not an empty outbox: the wait goes on.
			if state, err := p.sample(time.Now()); err == nil && state.OutboxPending == 0 {
				return nil
			}
		}
		select {
		case <-poll.C:
		case <-deadline.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// result is what the pipeline has come to so far.
func (p *pipeline) result() pipelineResult {
	result := p.events.result()
	result.Repeated = p.repeats.count()
	return result
}

// pipelineSample is the state of the pipeline, and of the process of the
// harness that runs it, at one moment of the run.
type pipelineSample struct {
	// At is the time since the load started.
	At time.Duration
	// RSSBytes and Goroutines are those of the harness: the relay and the
	// consumer run in its process.
	RSSBytes   float64
	Goroutines float64
	// OutboxPending is outbox_pending_rows and OutboxAge
	// outbox_oldest_age_seconds: the events not sent yet, and how long the
	// oldest of them has waited.
	OutboxPending float64
	OutboxAge     time.Duration
	// ConsumerLag is kafka_consumer_lag summed over the partitions.
	ConsumerLag float64
	// WatchdogStalls is watchdog_stalls_total of the harness, summed over
	// the loops.
	WatchdogStalls float64
}

// sample reads the state of the pipeline now.
func (p *pipeline) sample(loadStarted time.Time) (pipelineSample, error) {
	at := time.Since(loadStarted)
	// The metrics of the queue are read from the table at this moment; when
	// the database does not answer they are missing, and the sample fails.
	gathered, err := p.registry.Gather()
	if err != nil {
		return pipelineSample{}, fmt.Errorf("read the metrics of the pipeline: %w", err)
	}
	families := map[string]*dto.MetricFamily{}
	for _, family := range gathered {
		families[family.GetName()] = family
	}

	taken := pipelineSample{At: at, Goroutines: float64(runtime.NumGoroutine())}
	var age float64
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &taken.RSSBytes},
		{"outbox_pending_rows", &taken.OutboxPending},
		{"outbox_oldest_age_seconds", &age},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return pipelineSample{}, fmt.Errorf("the pipeline: %w", err)
		}
	}
	taken.OutboxAge = time.Duration(age * float64(time.Second))
	// A partition has a lag once a message of it was read, and a loop a
	// count of stalls once it has worked: until then there is no series,
	// and nothing to add.
	taken.ConsumerLag = sum(families["kafka_consumer_lag"])
	taken.WatchdogStalls = sum(families[watchdogStallsMetric])
	return taken, nil
}

// stop stops the relay and the consumer and closes what the pipeline opened.
// It may be called more than once, and on a pipeline that did not start.
func (p *pipeline) stop() {
	if p.cancel != nil {
		p.cancel()
		// The consumer commits its offsets and leaves the group, the relay
		// gives up its lease: both need Kafka and the pool until they return.
		<-p.relayDone
		<-p.consumerDone
		p.cancel = nil
	}
	if p.producer != nil {
		p.producer.Close()
		p.producer = nil
	}
	if p.pool != nil {
		p.pool.Close()
		p.pool = nil
	}
	if p.logFile != nil {
		_ = p.logFile.Close()
		p.logFile = nil
	}
}
