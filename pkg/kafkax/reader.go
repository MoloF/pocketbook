package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// From is where a Reader starts its topics' partitions.
type From int

const (
	// FromStart reads every partition from its first record, transaction
	// control records included: a copy rebuilt at every start.
	FromStart From = iota
	// FromEnds reads every partition from the end it had when the reader
	// took the ends, by offset however long its group takes to join: what
	// is written from then on.
	FromEnds
)

// A Reader's fetches. A fetch's records are in memory at once: with the
// client's default of 50 MB a fetch, reading an uncompacted topic took twice
// a service's memory, and the process kept it. A quarter MiB reads as fast.
const (
	readerFetchMaxWait  = 500 * time.Millisecond
	readerFetchMaxBytes = 256 << 10
)

// The pauses between attempts to learn the partitions' ends.
const (
	readerRetryMin = 100 * time.Millisecond
	readerRetryMax = 5 * time.Second
)

// ReaderConfig configures a Reader.
type ReaderConfig struct {
	// Brokers are the addresses the client first connects to.
	Brokers []string
	// SASL is the account the client signs in with; none speaks PLAINTEXT.
	SASL SASL
	// Topics are the topics the reader reads.
	Topics []string
	// GroupPrefix begins the name of the consumer group; the rest is made
	// up at every start, so that a group is never reused.
	GroupPrefix string
	// From is where every partition starts.
	From From
	// LeaveTimeout is the time Close has to leave the group. With Kafka away
	// the client would try for half a minute; the broker drops a group left
	// behind once its session runs out.
	LeaveTimeout time.Duration
	// Options are added after the reader's own client options: a test
	// reaches the reader's connections through them.
	Options []kgo.Opt
}

// Validate checks what the types of the fields do not.
func (c ReaderConfig) Validate() error {
	switch {
	case len(c.Brokers) == 0:
		return errors.New("kafka brokers: at least one address is needed")
	case len(c.Topics) == 0:
		return errors.New("kafka topics: at least one topic is needed")
	case c.GroupPrefix == "":
		return errors.New("kafka reader group prefix: must not be empty")
	case c.From != FromStart && c.From != FromEnds:
		return fmt.Errorf("kafka reader start: %d is neither FromStart nor FromEnds", c.From)
	case c.LeaveTimeout <= 0:
		return errors.New("kafka reader leave timeout: must be positive")
	}
	return c.SASL.Validate()
}

// Reader reads topics in a consumer group of its own that commits nothing.
// Every instance of a service reads every partition, and a restart starts
// where From says, never at an offset committed before.
//
// One goroutine reads: Ends, Run and ReadToEnds are not for concurrent use.
// The records of a partition come in their order.
type Reader struct {
	cfg    ReaderConfig
	group  string
	client *kgo.Client
	logger *slog.Logger

	// started is closed when the reading begins. A partition of FromEnds
	// starts no earlier: whatever is written after Ends returns is read.
	started   chan struct{}
	startOnce sync.Once

	mu sync.Mutex
	// ends are the ends of the partitions when the reader took them, by
	// topic and partition; next the offset after the last record handed on.
	ends map[string]map[int32]int64
	next map[string]map[int32]int64
}

// NewReader returns a reader of the topics. Its client starts to join the
// group at once; Close leaves it.
func NewReader(cfg ReaderConfig, logger *slog.Logger) (*Reader, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("make the name of the group: %w", err)
	}
	r := &Reader{
		cfg:     cfg,
		group:   cfg.GroupPrefix + id.String(),
		logger:  logger,
		started: make(chan struct{}),
		next:    map[string]map[int32]int64{},
	}
	if r.client, err = kgo.NewClient(r.options()...); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Reader) options() []kgo.Opt {
	options := []kgo.Opt{
		kgo.SeedBrokers(r.cfg.Brokers...),
		kgo.ConsumerGroup(r.group),
		kgo.ConsumeTopics(r.cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(readerFetchMaxWait),
		kgo.FetchMaxBytes(readerFetchMaxBytes),
		kgo.FetchMaxPartitionBytes(readerFetchMaxBytes),
	}
	options = append(options, r.cfg.SASL.options()...)
	if r.cfg.From == FromEnds {
		options = append(options, kgo.AdjustFetchOffsetsFn(r.startAtEnds))
	} else {
		options = append(options,
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			// A control record moves the position as any record does: a
			// partition that ends with one is read to its end only so.
			kgo.KeepControlRecords())
	}
	return append(options, r.cfg.Options...)
}

// Ends returns the partitions' ends, by topic and partition, as they were
// when the reader first asked: it asks until Kafka answers, and later calls
// return a copy of the same at once. With FromStart only the partitions that
// hold records are there, the ends the reader has to come to; with FromEnds
// a partition made later is not, and starts at its start. The error is
// ctx's, done first.
func (r *Reader) Ends(ctx context.Context) (map[string]map[int32]int64, error) {
	if ends := r.knownEnds(); ends != nil {
		return ends, nil
	}
	admin := kadm.NewClient(r.client)
	pauses := NewBackoff(readerRetryMin, readerRetryMax, 0)
	for {
		ends, err := r.askEnds(ctx, admin)
		if err == nil {
			r.mu.Lock()
			r.ends = ends
			r.mu.Unlock()
			return r.knownEnds(), nil
		}
		if ctx.Err() == nil {
			r.logger.Warn("the ends of the partitions are not known yet", "group", r.group, "topics", r.cfg.Topics, "error", err.Error())
		}
		if !pauses.Wait(ctx) {
			return nil, ctx.Err()
		}
	}
}

// knownEnds returns a copy of the ends, nil before they are known: the
// reader goes on reading its own.
func (r *Reader) knownEnds() map[string]map[int32]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ends == nil {
		return nil
	}
	ends := make(map[string]map[int32]int64, len(r.ends))
	for topic, partitions := range r.ends {
		ends[topic] = maps.Clone(partitions)
	}
	return ends
}

// askEnds asks Kafka once. The starts come first: a partition whose start
// is its end holds nothing to read.
func (r *Reader) askEnds(ctx context.Context, admin *kadm.Client) (map[string]map[int32]int64, error) {
	var starts kadm.ListedOffsets
	if r.cfg.From == FromStart {
		var err error
		if starts, err = listed(admin.ListStartOffsets(ctx, r.cfg.Topics...)); err != nil {
			return nil, fmt.Errorf("the starts of the partitions: %w", err)
		}
	}
	ends, err := listed(admin.ListEndOffsets(ctx, r.cfg.Topics...))
	if err != nil {
		return nil, fmt.Errorf("the ends of the partitions: %w", err)
	}
	toReach := make(map[string]map[int32]int64, len(r.cfg.Topics))
	for _, topic := range r.cfg.Topics {
		// A copy read from the start of a topic that is not there yet would
		// be ready at once, and empty.
		if r.cfg.From == FromStart && len(ends[topic]) == 0 {
			return nil, fmt.Errorf("the topic %s has no partitions", topic)
		}
		toReach[topic] = map[int32]int64{}
		for partition, end := range ends[topic] {
			if start, found := starts.Lookup(topic, partition); !found || start.Offset < end.Offset {
				toReach[topic][partition] = end.Offset
			}
		}
	}
	return toReach, nil
}

// listed returns a listing's offsets, or its first error.
func listed(offsets kadm.ListedOffsets, err error) (kadm.ListedOffsets, error) {
	if err == nil {
		err = offsets.Error()
	}
	return offsets, err
}

// Run reads until ctx is done and hands every fetch to handle on Run's
// goroutine. A fetch that failed in part is logged and the reading goes on:
// Kafka away is asked again.
func (r *Reader) Run(ctx context.Context, handle func(kgo.Fetches)) {
	_ = r.read(ctx, handle, func() bool { return false })
}

// ReadToEnds reads as Run does up to the ends of Ends and returns nil once
// it has handed them on; the error of ctx when it is done first. A reader of
// FromEnds is there at once.
func (r *Reader) ReadToEnds(ctx context.Context, handle func(kgo.Fetches)) error {
	return r.read(ctx, handle, r.atEnds)
}

func (r *Reader) read(ctx context.Context, handle func(kgo.Fetches), done func() bool) error {
	if _, err := r.Ends(ctx); err != nil {
		return err
	}
	r.start()
	for !done() {
		fetches := r.client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			r.logger.Error("kafka fetch failed", "group", r.group, "topic", topic, "partition", partition, "error", err.Error())
		})
		handle(fetches)
		r.handedOn(fetches)
	}
	return nil
}

func (r *Reader) start() {
	r.startOnce.Do(func() { close(r.started) })
}

// handedOn moves every partition of the fetches past its last record.
func (r *Reader) handedOn(fetches kgo.Fetches) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
		if n := len(fetched.Records); n > 0 {
			if r.next[fetched.Topic] == nil {
				r.next[fetched.Topic] = map[int32]int64{}
			}
			r.next[fetched.Topic][fetched.Partition] = fetched.Records[n-1].Offset + 1
		}
	})
}

// atEnds tells whether every partition is handed on up to its end of Ends.
func (r *Reader) atEnds() bool {
	if r.cfg.From == FromEnds {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for topic, ends := range r.ends {
		for partition, end := range ends {
			if r.next[topic][partition] < end {
				return false
			}
		}
	}
	return true
}

// startAtEnds starts every partition the group gets at its end of Ends, or
// past the last record handed on when that is further: a group that lost
// its membership goes on where it stopped. A partition made after the ends
// were taken holds nothing older, and starts at its start.
func (r *Reader) startAtEnds(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	select {
	case <-r.started:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for topic, partitions := range assigned {
		for partition := range partitions {
			end, known := r.ends[topic][partition]
			next, seen := r.next[topic][partition]
			switch {
			case seen && (!known || next > end):
				partitions[partition] = kgo.NewOffset().At(next)
			case known:
				partitions[partition] = kgo.NewOffset().At(end)
			default:
				partitions[partition] = kgo.NewOffset().AtStart()
			}
		}
	}
	return assigned, nil
}

// DeadLetter writes a record the reader handed on to its topic's
// dead-letter topic: its key, value and headers, and the reason in one more
// header. What to do with a record the service cannot use is the service's
// to decide, and a write that failed is the caller's to try again.
func (r *Reader) DeadLetter(ctx context.Context, record *kgo.Record, reason string) error {
	deadLetter := &kgo.Record{
		Topic:   record.Topic + DLQSuffix,
		Key:     record.Key,
		Value:   record.Value,
		Headers: append(slices.Clone(record.Headers), kgo.RecordHeader{Key: HeaderDLQReason, Value: []byte(reason)}),
	}
	return r.client.ProduceSync(ctx, deadLetter).FirstErr()
}

// Close leaves the group within LeaveTimeout and closes the client.
func (r *Reader) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.LeaveTimeout)
	defer cancel()
	if err := r.client.LeaveGroupContext(ctx); err != nil {
		r.logger.Warn("kafka group not left", "group", r.group, "error", err.Error())
	}
	r.client.Close()
}
