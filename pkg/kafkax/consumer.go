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

// watchdogLoop names the handler attempts to the watchdog.
const watchdogLoop = "kafka-consumer"

// ConsumerConfig configures a Consumer.
type ConsumerConfig struct {
	// Brokers are the addresses the client first connects to; it learns the
	// rest of the cluster from them.
	Brokers []string
	// SASL is the account the client signs in with; none speaks PLAINTEXT.
	SASL SASL
	// Group is the consumer group; a service's instances in one group share
	// its topics' partitions.
	Group string
	// Topics are the topics the group reads.
	Topics []string

	// Workers is the number of workers per partition. A key's messages
	// always go to the same worker.
	Workers int
	// QueueSize bounds the messages waiting for one worker. A full queue
	// pauses the partition.
	QueueSize int

	// HandlerTimeout bounds one handler attempt.
	HandlerTimeout time.Duration
	// RetryMinDelay is the pause after a message's first failed attempt and
	// RetryMaxDelay the longest one; the pause doubles between them.
	// Attempts are unlimited.
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
	// RetryJitter moves every pause by up to this share of itself, either
	// way: 0.2 is 20 %.
	RetryJitter float64

	// CommitInterval is how often processed offsets are committed; they are
	// also committed when a partition is revoked and when the consumer stops.
	CommitInterval time.Duration
	// CommitTimeout bounds one commit, and the group leave at a stop too:
	// with Kafka away, a stop takes this long and no more.
	CommitTimeout time.Duration

	// FetchMaxWait is how long a broker holds an empty fetch. A resumed
	// partition waits for the fetch in flight, so this also bounds that wait.
	FetchMaxWait time.Duration
	// FetchMaxBytes bounds one fetch across its partitions and
	// FetchMaxPartitionBytes one partition's share of it. Together they bound
	// what the client holds fetched and not yet handed out; the library's
	// defaults are 50 MB and 1 MB. A larger record still comes, alone: the
	// broker always returns a partition's first batch whole.
	FetchMaxBytes          int32
	FetchMaxPartitionBytes int32

	// Signals tell the caller what happens to the partitions.
	Signals Signals
}

// Signals are called when the consumer gets, loses, pauses or resumes a
// partition, so that tests wait for them instead of sleeping. A nil function
// is skipped; the others run on the consumer's goroutines and must not
// block.
type Signals struct {
	Assigned func(topic string, partition int32)
	Revoked  func(topic string, partition int32)
	// Paused: a queue of the partition is full, and it is no longer fetched.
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
		// The Java client's default; the Go library waits ten times as long.
		FetchMaxWait: 500 * time.Millisecond,
		// As the line readers, which read without a group.
		FetchMaxBytes:          256 << 10,
		FetchMaxPartitionBytes: 256 << 10,
	}
}

// Validate checks what the types of the fields do not.
func (c ConsumerConfig) Validate() error {
	if err := c.validateWork(); err != nil {
		return err
	}
	if err := c.SASL.Validate(); err != nil {
		return err
	}
	return c.validateCommitsAndFetches()
}

// validateWork checks what the consumer reads and how its workers retry.
func (c ConsumerConfig) validateWork() error {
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
	}
	return nil
}

// validateCommitsAndFetches checks the commit and fetch bounds.
func (c ConsumerConfig) validateCommitsAndFetches() error {
	switch {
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

// Consumer reads one consumer group's topics and hands every message to the
// handler registered for its event type.
//
// Run takes the messages one at a time and queues each with a worker of its
// partition chosen by the key's hash: a key's messages are processed in the
// order they were written, different keys at once. A full queue pauses its
// partition until the workers catch up; the other partitions go on. A worker
// retries a message until its handler succeeds, and one that can never be
// processed goes to the dead-letter topic. A partition's committed offset is
// its first unprocessed message, whatever the other workers finished after
// it. When a partition is revoked or the consumer stops, the partition's
// workers stop and what they processed is committed before it is given up.
type Consumer struct {
	cfg      ConsumerConfig
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// handlers, by event type, are registered before Run and only read
	// after.
	handlers map[string]handler
	running  atomic.Bool

	lag         *prometheus.GaugeVec
	deadLetters *prometheus.CounterVec

	// client is set by Run before the first record is taken; onAssigned and
	// onRevoked may run earlier and use the client they are given.
	client *kgo.Client
	// sendToDLQ is a field so that a test can make a dead-letter write fail.
	sendToDLQ func(ctx context.Context, record *kgo.Record) error
	// clientOptions let a test stand between the client and the broker.
	clientOptions []kgo.Opt

	// mu guards partitions, the ones this consumer holds now.
	mu         sync.Mutex
	partitions map[topicPartition]*partition
	// commitMu serializes commits. A periodic commit between a revoked
	// partition's last commit and its removal from partitions would commit
	// an offset of a partition that already belongs to another consumer.
	commitMu sync.Mutex
}

// handler processes one message's value.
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

// Collectors returns the consumer's metrics for Telemetry.Register. They are
// labelled by group, topic and partition, never by player or bet: a label
// value per player would make a time series per player.
func (c *Consumer) Collectors() []prometheus.Collector {
	return []prometheus.Collector{c.lag, c.deadLetters}
}

// Handle registers handle for the events of type E, a pointer to a generated
// protobuf message such as *betv1.BetAccepted. The consumer picks a
// message's handler by its event-type header, decodes the value and calls
// handle with the event under the sender's trace.
//
// handle returns nil once the event is processed. An error wrapped with
// Permanent sends the message to the dead-letter topic; any other error
// retries it while the key's later messages wait. The context ends when the
// attempt times out, the partition is revoked or the consumer stops, and
// handle has to return then.
//
// A message whose type has no handler is skipped: a new event added to a
// topic is nothing to a consumer that does not know it.
//
// Handle is called before Run.
func Handle[E proto.Message](c *Consumer, handle func(ctx context.Context, event E) error) error {
	return register(c, handle, nil)
}

// HandleWithTombstones is Handle for a compacted topic whose writer removes
// a key with a tombstone: a message with E's event-type and no value at all.
// Such a message goes to tombstone instead of handle, and its error counts
// as handle's. A value of no bytes is no tombstone: it decodes as an E and
// goes to handle, which may refuse it.
//
// HandleWithTombstones is called before Run.
func HandleWithTombstones[E proto.Message](c *Consumer, handle func(ctx context.Context, event E) error, tombstone func(ctx context.Context) error) error {
	if tombstone == nil {
		return errors.New("kafka handler: no function for the tombstones")
	}
	return register(c, handle, tombstone)
}

// register registers handle for E's events; with tombstone set, a message
// without a value goes to it instead.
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
		// The client gives a tombstone's value as nil, and a value of no
		// bytes as an empty slice that is not nil.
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
		// of its topics: no event written before a service's first start is
		// skipped.
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(c.cfg.FetchMaxWait),
		kgo.FetchMaxBytes(c.cfg.FetchMaxBytes),
		kgo.FetchMaxPartitionBytes(c.cfg.FetchMaxPartitionBytes),
		// The offsets are committed by commit: the client knows what it
		// handed out, not what the workers have processed.
		kgo.DisableAutoCommit(),
		// While the loop below holds a record it has taken and not yet
		// queued, the client runs neither onAssigned nor onRevoked: a
		// record never meets a partition that is being given up.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		// With no function of its own for lost partitions, the client calls
		// this one for them too.
		kgo.OnPartitionsRevoked(c.onRevoked),
	)
	options = append(options, c.cfg.SASL.options()...)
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
		// not handed out, and drops that part of a paused partition to fetch
		// it again later: taking one record means no record is ever held
		// here that the queues have no room for.
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			// A record that came with the cancellation is not noted as
			// taken, so its offset is not committed and it comes again.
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

	// No periodic commit from here on: onRevoked makes the last one.
	stopCommits()
	<-commitsStopped

	// Leaving the group makes the client call onRevoked for every partition
	// still held, so the workers stop and their offsets are committed before
	// the group hands the partitions on. With no broker answering, the
	// client would retry the leave for half a minute; it gets a commit's
	// time instead, and the group drops a silent member when its session
	// ends. Close waits for onRevoked either way.
	client.AllowRebalance()
	leaveCtx, cancelLeave := context.WithTimeout(context.Background(), c.cfg.CommitTimeout)
	defer cancelLeave()
	if err := client.LeaveGroupContext(leaveCtx); err != nil {
		c.logger.Warn("kafka group not left", "group", c.cfg.Group, "error", err.Error())
	}
	client.Close()
	return nil
}

// take queues a record with its key's worker and pauses the partition if
// that filled the queue. ctx is Run's.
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
	// The queue has room: a partition is paused from the moment one of its
	// queues fills until they are all half empty.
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

// commitEvery commits the processed offsets every CommitInterval until ctx
// ends.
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

// signal calls fn if the caller has set it.
func signal(fn func(topic string, partition int32), p *partition) {
	if fn != nil {
		fn(p.topic, p.number)
	}
}
