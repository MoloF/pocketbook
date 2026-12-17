package kafkax

import (
	"context"
	"hash/fnv"
	"strconv"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"golang.org/x/sync/errgroup"
)

type topicPartition struct {
	topic     string
	partition int32
}

// partition is one partition this consumer holds: its workers, their
// queues and the offsets they have processed.
type partition struct {
	topic  string
	number int32

	// queues holds one queue per worker. Only take sends to them.
	queues []chan *kgo.Record
	// ctx ends when the partition is given up: the attempts in flight are
	// cut off and the workers return.
	ctx     context.Context
	cancel  context.CancelFunc
	workers errgroup.Group

	// mu guards the fields below.
	mu      sync.Mutex
	offsets offsets
	// highWatermark is the partition's end as the last fetch saw it.
	highWatermark int64
	// committed is the offset of the last commit that succeeded; -1 before
	// the first one.
	committed int64
	// paused: the client was told not to fetch the partition.
	paused bool
}

// workerOf returns which of n workers the key's messages go to.
func workerOf(key []byte, n int) int {
	hash := fnv.New32a()
	_, _ = hash.Write(key) // never fails
	return int(hash.Sum32() % uint32(n))
}

// onAssigned is called by the client when the group gives this consumer
// partitions, before any of their records is handed out.
func (c *Consumer) onAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, numbers := range assigned {
		for _, number := range numbers {
			key := topicPartition{topic, number}
			if _, held := c.partitions[key]; held {
				continue
			}
			p := c.startPartition(topic, number)
			c.partitions[key] = p
			c.logger.Info("kafka partition assigned", "group", c.cfg.Group, "topic", topic, "partition", number)
			signal(c.cfg.Signals.Assigned, p)
		}
	}
}

// startPartition starts a partition's workers.
func (c *Consumer) startPartition(topic string, number int32) *partition {
	p := &partition{
		topic:     topic,
		number:    number,
		queues:    make([]chan *kgo.Record, c.cfg.Workers),
		committed: -1,
	}
	// Not Run's context: a worker stops only when its partition is given
	// up, which is also how the consumer stops.
	p.ctx, p.cancel = context.WithCancel(context.Background())
	for i := range p.queues {
		queue := make(chan *kgo.Record, c.cfg.QueueSize)
		p.queues[i] = queue
		p.workers.Go(func() error {
			c.work(p, queue)
			return nil
		})
	}
	return p
}

// work is one worker: it processes its queue's records in turn until the
// partition is given up.
func (c *Consumer) work(p *partition, queue <-chan *kgo.Record) {
	for {
		select {
		case <-p.ctx.Done():
			return
		case record := <-queue:
			if !c.process(p.ctx, record) {
				// The partition is given up with this record unprocessed.
				// The worker takes nothing after it: its offset stays
				// uncommitted, and the next reader starts from it.
				return
			}
			c.finish(p, record)
		}
	}
}

// finish notes a processed record and resumes the partition once its
// queues have emptied enough.
func (c *Consumer) finish(p *partition, record *kgo.Record) {
	p.mu.Lock()
	p.offsets.finish(record.Offset)
	c.reportLag(p)

	resumed := false
	if p.paused && p.hasRoom() {
		c.client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.number}})
		p.paused = false
		resumed = true
	}
	p.mu.Unlock()

	if resumed {
		signal(c.cfg.Signals.Resumed, p)
	}
}

// pause stops fetching the partition because queue, the one a record has
// just gone to, is full. The other partitions are read as before.
func (c *Consumer) pause(p *partition, queue chan *kgo.Record) {
	p.mu.Lock()
	// Checked again under the lock: the worker may have taken a record
	// since, and a partition paused with all its queues empty would never
	// be resumed.
	if p.paused || len(queue) < cap(queue) {
		p.mu.Unlock()
		return
	}
	c.client.PauseFetchPartitions(map[string][]int32{p.topic: {p.number}})
	p.paused = true
	p.mu.Unlock()

	signal(c.cfg.Signals.Paused, p)
}

// hasRoom tells whether the partition may be fetched again: every queue is
// at most half full. The client fetches a batch at every resume, so resuming
// at a full queue's first free place would have a partition that hovers
// there fetch a batch per record.
func (p *partition) hasRoom() bool {
	for _, queue := range p.queues {
		if len(queue) > cap(queue)/2 {
			return false
		}
	}
	return true
}

// onRevoked is called by the client when partitions are taken away: in a
// rebalance, when the group is lost, and for all of them when the consumer
// leaves. The client fetches none of their records any more and hands them
// on only after this returns.
func (c *Consumer) onRevoked(ctx context.Context, client *kgo.Client, revoked map[string][]int32) {
	var released []*partition
	c.mu.Lock()
	for topic, numbers := range revoked {
		for _, number := range numbers {
			if p := c.partitions[topicPartition{topic, number}]; p != nil {
				released = append(released, p)
			}
		}
	}
	c.mu.Unlock()
	if len(released) == 0 {
		// The client also calls at the end of every group session that
		// takes nothing away.
		return
	}

	// The workers first: an offset is committed only for what is processed,
	// and nothing more may get processed after the commit.
	for _, p := range released {
		p.cancel()
	}
	for _, p := range released {
		_ = p.workers.Wait() // the workers return no error
	}

	c.commitMu.Lock()
	c.commit(ctx, client, released)
	c.mu.Lock()
	for _, p := range released {
		delete(c.partitions, topicPartition{p.topic, p.number})
	}
	c.mu.Unlock()
	c.commitMu.Unlock()

	for _, p := range released {
		p.mu.Lock()
		if p.paused {
			// The client remembers a paused partition for as long as it
			// lives, and would not read it if it were assigned again.
			client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.number}})
			p.paused = false
		}
		p.mu.Unlock()
		// The partition is somebody else's to report now.
		c.lag.DeleteLabelValues(p.topic, strconv.Itoa(int(p.number)))
		c.logger.Info("kafka partition revoked", "group", c.cfg.Group, "topic", p.topic, "partition", p.number)
		signal(c.cfg.Signals.Revoked, p)
	}
}

// commit commits, for each partition with something new since its last
// commit, the offset of its first unprocessed record. The caller holds
// commitMu.
//
// A failed commit is not repeated here: the periodic commit tries again at
// the next tick, and after a partition's last commit the next reader starts
// from the commit before it and gets some messages again.
func (c *Consumer) commit(ctx context.Context, client *kgo.Client, partitions []*partition) {
	toCommit := committable(partitions)
	if len(toCommit) == 0 {
		return
	}

	commitCtx, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
	defer cancel()
	var commitErr error
	client.CommitOffsetsSync(commitCtx, toCommit,
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
			if err := commitError(response, err); err != nil {
				commitErr = err
			}
		})
	if commitErr != nil {
		// A periodic commit cut off by the consumer's stop is not worth a
		// line: the stop's own commit follows.
		if ctx.Err() == nil {
			c.logger.Warn("kafka offsets not committed", "group", c.cfg.Group, "error", commitErr.Error())
		}
		return
	}

	for _, p := range partitions {
		p.mu.Lock()
		if committed, ok := toCommit[p.topic][p.number]; ok {
			p.committed = committed.Offset
		}
		p.mu.Unlock()
	}
}

// committable returns, by topic and partition, the offsets commit sends.
func committable(partitions []*partition) map[string]map[int32]kgo.EpochOffset {
	toCommit := map[string]map[int32]kgo.EpochOffset{}
	for _, p := range partitions {
		p.mu.Lock()
		if p.offsets.hasCommittable && p.offsets.committable > p.committed {
			if toCommit[p.topic] == nil {
				toCommit[p.topic] = map[int32]kgo.EpochOffset{}
			}
			toCommit[p.topic][p.number] = kgo.EpochOffset{Epoch: p.offsets.epoch, Offset: p.offsets.committable}
		}
		p.mu.Unlock()
	}
	return toCommit
}

// commitError is the error the client reports a commit with: the request's,
// or the first partition's inside a response that arrived.
func commitError(response *kmsg.OffsetCommitResponse, err error) error {
	if err != nil {
		return err
	}
	for _, topic := range response.Topics {
		for _, partition := range topic.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return err
			}
		}
	}
	return nil
}

// reportLag sets the partition's kafka_consumer_lag: how far its first
// unprocessed record is from its end as the last fetch reported it. Records
// written since are counted from the next fetch on. The caller holds p.mu.
func (c *Consumer) reportLag(p *partition) {
	position, seen := p.offsets.position()
	if !seen {
		return
	}
	c.lag.WithLabelValues(p.topic, strconv.Itoa(int(p.number))).Set(float64(max(p.highWatermark-position, 0)))
}
