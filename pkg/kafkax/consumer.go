package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogLoop is the name the attempts of the handlers are watched under.
const watchdogLoop = "kafka-consumer"

// ConsumerConfig is the configuration of a Consumer.
type ConsumerConfig struct {
	// Brokers are the addresses the client first connects to; it learns the
	// rest of the cluster from them.
	Brokers []string
	// Group is the consumer group. The instances of a service that share a
	// group share the partitions of its topics.
	Group string
	// Topics are the topics the group reads.
	Topics []string

	// Workers is the number of workers of one partition. The messages of
	// one key always go to the same worker.
	Workers int
	// QueueSize is how many messages wait for one worker at most. A full
	// queue stops the reading of the partition.
	QueueSize int

	// HandlerTimeout is the time one attempt of a handler has.
	HandlerTimeout time.Duration
	// RetryMinDelay and RetryMaxDelay are the pause after the first failed
	// attempt at a message and the longest one; the pause doubles from one
	// to the other. There is no limit on the number of attempts.
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
	// RetryJitter moves every pause by up to this share of itself, either
	// way: 0.2 is 20 %.
	RetryJitter float64

	// CommitInterval is how often the offsets of the processed messages are
	// committed. They are also committed when a partition is taken away and
	// when the consumer stops.
	CommitInterval time.Duration
	// CommitTimeout is the time one commit has. Leaving the group, when the
	// consumer stops, has as long: with Kafka away, a stop takes this time
	// and no more.
	CommitTimeout time.Duration

	// FetchMaxWait is how long a broker holds a fetch that has nothing to
	// return. A partition whose reading is resumed waits for the fetch in
	// flight to return first, so this is also the longest such wait.
	FetchMaxWait time.Duration
	// FetchMaxBytes is the most one fetch brings back, over all the
	// partitions it asks for, and FetchMaxPartitionBytes the most it brings
	// back of one partition. They bound the memory of what the client holds
	// fetched and not handed out yet; the defaults of the client library
	// are 50 MB and 1 MB. A record larger than either still comes, alone:
	// the broker always returns the first batch of a partition whole.
	FetchMaxBytes          int32
	FetchMaxPartitionBytes int32

	// Signals tell the caller what happens to the partitions.
	Signals Signals
}

// Signals are called when the consumer gets, loses, stops reading or reads
// again a partition. Tests wait for them instead of sleeping. A nil
// function is not called. They run on the goroutines of the consumer and
// must not block.
type Signals struct {
	Assigned func(topic string, partition int32)
	Revoked  func(topic string, partition int32)
	// Paused: a queue of the partition is full, no more of it is read.
	Paused func(topic string, partition int32)
	// Resumed: the queues have room again.
	Resumed func(topic string, partition int32)
}

// DefaultConsumerConfig returns the values a service starts with. The
// brokers, the group and the topics are for the service to fill in.
func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{
		Workers:        4,
		QueueSize:      64,
		HandlerTimeout: 10 * time.Second,
		RetryMinDelay:  100 * time.Millisecond,
		RetryMaxDelay:  10 * time.Second,
		RetryJitter:    0.2,
		CommitInterval: time.Second,
		CommitTimeout:  5 * time.Second,
		// The default of the Java client. The client library waits ten
		// times as long.
		FetchMaxWait: 500 * time.Millisecond,
		// As the readers of the line, which read without a group
		// (DEC-100137).
		FetchMaxBytes:          256 << 10,
		FetchMaxPartitionBytes: 256 << 10,
	}
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c ConsumerConfig) Validate() error {
	switch {
	case len(c.Brokers) == 0:
		return errors.New("kafka brokers: at least one address is needed")
	case c.Group == "":
		return errors.New("kafka consumer group: must not be empty")
	case len(c.Topics) == 0:
		return errors.New("kafka topics: at least one topic is needed")
	case c.Workers < 1:
		return errors.New("kafka workers: at least one worker is needed")
	case c.QueueSize < 1:
		return errors.New("kafka worker queue size: must be at least 1")
	case c.HandlerTimeout <= 0:
		return errors.New("kafka handler timeout: must be positive")
	case c.RetryMinDelay <= 0:
		return errors.New("kafka retry min delay: must be positive")
	case c.RetryMaxDelay < c.RetryMinDelay:
		return errors.New("kafka retry max delay: must not be shorter than the min delay")
	case c.RetryJitter < 0 || c.RetryJitter >= 1:
		return errors.New("kafka retry jitter: must be at least 0 and below 1")
	case c.CommitInterval <= 0:
		return errors.New("kafka commit interval: must be positive")
	case c.CommitTimeout <= 0:
		return errors.New("kafka commit timeout: must be positive")
	// The client library takes nothing shorter.
	case c.FetchMaxWait < 10*time.Millisecond:
		return errors.New("kafka fetch max wait: must be at least 10ms")
	case c.FetchMaxBytes <= 0:
		return errors.New("kafka fetch max bytes: must be positive")
	case c.FetchMaxPartitionBytes <= 0:
		return errors.New("kafka fetch max partition bytes: must be positive")
	case c.FetchMaxPartitionBytes > c.FetchMaxBytes:
		return errors.New("kafka fetch max partition bytes: must not be above the fetch max bytes")
	}
	return nil
}

// Consumer reads the topics of one consumer group and hands every message
// to the handler registered for its event type.
//
// How it reads, in the order a message meets it:
//
//  1. One goroutine, Run itself, takes the messages from the client one at
//     a time and puts each into the queue of a worker of its partition. The
//     worker is chosen by the hash of the key, so the messages of one key
//     are processed in the order they were written, while different keys
//     are processed at once.
//  2. The queues are bounded. When one is full, the partition is no longer
//     read until its workers have caught up; the other partitions go on.
//  3. A worker tries a message until its handler succeeds; a message that
//     can never be processed goes to the dead-letter topic.
//  4. The offset committed for a partition is the offset of its first
//     message that is not processed yet, whatever the other workers have
//     finished after it.
//  5. When a partition is taken away, or the consumer stops, the workers of
//     the partition stop, what they have processed is committed, and only
//     then the partition is given up.
type Consumer struct {
	cfg      ConsumerConfig
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// handlers are the handlers by event type. They are registered before
	// Run and only read after.
	handlers map[string]handler
	running  atomic.Bool

	lag         *prometheus.GaugeVec
	deadLetters *prometheus.CounterVec

	// client is set by Run before the first record is taken. The functions
	// the client itself calls, onAssigned and onRevoked, may run earlier
	// and use the client they are given.
	client *kgo.Client
	// sendToDLQ writes one record to a dead-letter topic. A field, so that
	// a test can make the write fail.
	sendToDLQ func(ctx context.Context, record *kgo.Record) error
	// clientOptions are added to the options of the client. A test puts
	// itself between the client and the broker with them.
	clientOptions []kgo.Opt

	// mu guards partitions: the partitions this consumer holds now.
	mu         sync.Mutex
	partitions map[topicPartition]*partition
	// commitMu makes one commit follow another. A periodic commit that
	// could run between the last commit of a partition being given up and
	// its removal from partitions would commit an offset of a partition
	// that already belongs to another consumer.
	commitMu sync.Mutex
}

// handler processes the value of one message.
type handler func(ctx context.Context, value []byte) error

// NewConsumer returns a consumer that has not connected to anything yet.
// The handlers are registered with Handle, then Run reads.
func NewConsumer(cfg ConsumerConfig, logger *slog.Logger, watchdog *obs.Watchdog) (*Consumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// The group is a label of its own: two consumers of one process, each
	// with its group, then register their metrics side by side.
	group := prometheus.Labels{"group": cfg.Group}
	return &Consumer{
		cfg:        cfg,
		logger:     logger,
		watchdog:   watchdog,
		handlers:   map[string]handler{},
		partitions: map[topicPartition]*partition{},
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:        "kafka_consumer_lag",
			Help:        "Messages of a partition that are written and not processed yet, as the consumer last saw the end of the partition.",
			ConstLabels: group,
		}, []string{"topic", "partition"}),
		deadLetters: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "dlq_messages_total",
			Help:        "Messages sent to a dead-letter topic, by the topic they came from.",
			ConstLabels: group,
		}, []string{"topic"}),
	}, nil
}

// Collectors returns the metrics of the consumer, for Telemetry.Register.
//
// Their labels are the group, the topic and the partition, never a player
// or a bet: a label value per player would create a time series for each.
func (c *Consumer) Collectors() []prometheus.Collector {
	return []prometheus.Collector{c.lag, c.deadLetters}
}

// Handle registers the handler of the events of type E, the pointer to a
// generated protobuf message such as *betv1.BetAccepted. The consumer finds
// the handler of a message by its event-type header, decodes the value and
// calls handle with the event and a context that continues the trace of the
// sender.
//
// handle returns nil once the event is processed. An error wrapped with
// Permanent sends the message to the dead-letter topic; any other error
// makes the consumer try the message again, and the later messages of the
// same key wait. The context is cancelled when the attempt runs out of time,
// when the partition is taken away and when the consumer stops: a handler
// has to return then.
//
// A message whose type has no handler is skipped: a new event added to a
// topic is nothing to a consumer that does not know it.
//
// Handle is called before Run.
func Handle[E proto.Message](c *Consumer, handle func(ctx context.Context, event E) error) error {
	return register(c, handle, nil)
}

// HandleWithTombstones is Handle for a compacted topic whose writer takes a
// key out with a tombstone: a message with the event-type of E and no value
// at all. tombstone is called for such a message instead of handle, and its
// error counts as one of handle. A value of no bytes is no tombstone: it is
// decoded as an event of E and handed to handle, which may refuse it.
//
// HandleWithTombstones is called before Run.
func HandleWithTombstones[E proto.Message](c *Consumer, handle func(ctx context.Context, event E) error, tombstone func(ctx context.Context) error) error {
	if tombstone == nil {
		return errors.New("kafka handler: no function for the tombstones")
	}
	return register(c, handle, tombstone)
}

// register registers the handler of the events of type E; with tombstone,
// a message without a value goes to it.
func register[E proto.Message](c *Consumer, handle func(ctx context.Context, event E) error, tombstone func(ctx context.Context) error) error {
	var zero E
	if proto.Message(zero) == nil {
		return errors.New("kafka handler: the event type must be a generated protobuf message, not an interface")
	}
	// A nil pointer to a generated message still knows its descriptor.
	eventType := string(zero.ProtoReflect().Descriptor().FullName())

	if c.running.Load() {
		return fmt.Errorf("kafka handler of %s: registered after Run", eventType)
	}
	if _, taken := c.handlers[eventType]; taken {
		return fmt.Errorf("kafka handler of %s: registered twice", eventType)
	}
	c.handlers[eventType] = func(ctx context.Context, value []byte) error {
		// The client gives the value of a tombstone as nil, and a value of
		// no bytes as an empty slice that is not nil.
		if value == nil && tombstone != nil {
			return tombstone(ctx)
		}
		event := zero.ProtoReflect().New().Interface().(E)
		if err := proto.Unmarshal(value, event); err != nil {
			// The same bytes will not decode next time either.
			return Permanent(fmt.Errorf("decode %s: %w", eventType, err))
		}
		return handle(ctx, event)
	}
	return nil
}

// Run joins the group and processes messages until ctx is cancelled. It then
// stops the workers, commits what they have processed, leaves the group and
// returns nil. It returns an error only when the client cannot be created.
//
// Run is called once.
func (c *Consumer) Run(ctx context.Context) error {
	if !c.running.CompareAndSwap(false, true) {
		return errors.New("kafka consumer: Run called twice")
	}

	options := append(producerOptions(),
		kgo.SeedBrokers(c.cfg.Brokers...),
		kgo.ConsumerGroup(c.cfg.Group),
		kgo.ConsumeTopics(c.cfg.Topics...),
		// A group that has committed nothing yet starts at the beginning
		// of its topics: no event written before the first start of a
		// service is skipped.
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(c.cfg.FetchMaxWait),
		kgo.FetchMaxBytes(c.cfg.FetchMaxBytes),
		kgo.FetchMaxPartitionBytes(c.cfg.FetchMaxPartitionBytes),
		// The offsets are committed here, by commit: the client knows what
		// it handed out, not what the workers have processed.
		kgo.DisableAutoCommit(),
		// While the loop below holds a record it has taken and not yet
		// queued, the client runs neither onAssigned nor onRevoked: a
		// record never meets a partition that is being given up.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		// Without a function of its own for partitions that are lost, the
		// client calls this one for them too.
		kgo.OnPartitionsRevoked(c.onRevoked),
	)
	client, err := kgo.NewClient(append(options, c.clientOptions...)...)
	if err != nil {
		return fmt.Errorf("kafka consumer: %w", err)
	}
	c.client = client
	if c.sendToDLQ == nil {
		c.sendToDLQ = deadLetterWriter(client)
	}

	commitCtx, stopCommits := context.WithCancel(context.Background())
	commitsStopped := make(chan struct{})
	go func() {
		defer close(commitsStopped)
		c.commitEvery(commitCtx)
	}()

	for {
		// One record at a time. The client keeps what it has fetched and
		// not handed out, and when a partition is paused it drops that
		// part and fetches it again later: taking one record means no
		// record is ever held here that the queues have no room for.
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			// A record that came with the cancellation is left alone: it
			// is not noted as taken, so its offset is not committed and
			// it comes again.
			break
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.logger.Error("kafka fetch failed",
				"group", c.cfg.Group, "topic", topic, "partition", partition, "error", err.Error())
		})
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			for _, record := range fetched.Records {
				c.take(ctx, record, fetched.HighWatermark)
			}
		})
		client.AllowRebalance()
	}

	// No periodic commit from here on: the last one is made by onRevoked.
	stopCommits()
	<-commitsStopped

	// Leaving the group makes the client call onRevoked for every partition
	// still held: the workers stop and their offsets are committed before
	// the group gives the partitions to somebody else.
	//
	// The leave itself is a request to a broker, and the client keeps
	// trying it for half a minute when no broker answers. A stop must not
	// take that long, so the request gets the time of a commit. If it does
	// not get through, the group notices the missing member by its session
	// timeout. Close waits for onRevoked whatever happens to the request.
	client.AllowRebalance()
	leaveCtx, cancelLeave := context.WithTimeout(context.Background(), c.cfg.CommitTimeout)
	defer cancelLeave()
	if err := client.LeaveGroupContext(leaveCtx); err != nil {
		c.logger.Warn("kafka group not left", "group", c.cfg.Group, "error", err.Error())
	}
	client.Close()
	return nil
}

// take hands one record to the worker of its key and stops the reading of
// the partition if that filled the queue of the worker. ctx is the context
// of Run.
func (c *Consumer) take(ctx context.Context, record *kgo.Record, highWatermark int64) {
	c.mu.Lock()
	p := c.partitions[topicPartition{record.Topic, record.Partition}]
	c.mu.Unlock()
	if p == nil {
		// The client hands out records of assigned partitions only, and
		// rebalances wait for this function. Should it happen all the
		// same, the record is safe: nothing is committed for a partition
		// that is not held, so it comes again.
		c.logger.Error("kafka record of a partition that is not assigned",
			"group", c.cfg.Group, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
		return
	}

	p.mu.Lock()
	p.offsets.take(record.Offset, record.LeaderEpoch)
	p.highWatermark = highWatermark
	c.reportLag(p)
	p.mu.Unlock()

	queue := p.queues[workerOf(record.Key, len(p.queues))]
	select {
	// The queue has room: the partition is paused from the moment a queue
	// of it is full until the queues are half empty.
	case queue <- record:
	// Neither of the two below happens while that holds. They are here so
	// that a mistake in it could not hang the consumer when it stops: the
	// record is noted as taken and never processed, so it comes again.
	case <-p.ctx.Done():
		return
	case <-ctx.Done():
		return
	}
	if len(queue) == cap(queue) {
		c.pause(p, queue)
	}
}

// commitEvery commits the offsets of the processed messages every
// CommitInterval until ctx is cancelled.
func (c *Consumer) commitEvery(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.CommitInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.commitMu.Lock()
			c.mu.Lock()
			held := make([]*partition, 0, len(c.partitions))
			for _, p := range c.partitions {
				held = append(held, p)
			}
			c.mu.Unlock()
			c.commit(ctx, c.client, held)
			c.commitMu.Unlock()
		case <-ctx.Done():
			return
		}
	}
}

// signal calls a function of Signals if the caller has set it.
func signal(fn func(topic string, partition int32), p *partition) {
	if fn != nil {
		fn(p.topic, p.number)
	}
}
