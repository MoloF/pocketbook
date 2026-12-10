package kafkax

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// RM-0004 AC-05 together with RM-0004 AC-06. Under load a partition is given
// up in the state backpressure leaves it in: its reading stopped, a queue of
// its workers full, a message in the hands of a worker. The tests of the
// latter give up partitions whose queues never fill, and the one test of a
// paused partition that is taken away calls the consumer from inside,
// without a group. Here the group is real: a paused partition is given up at
// a stop and in a rebalance, no message of it is lost, and the consumer
// reads it again when the group gives it back.
//
// The logs of these tests are built so that only one worker of a partition
// can fill its queue, the one whose handler stands: the reading is stopped
// once, by that queue, and stays stopped. A test then has one signal to wait
// for and a state that does not move under it.

// keysOfWorker returns n keys, named after prefix, whose messages go to the
// given worker of a partition.
func keysOfWorker(prefix string, worker, workers, n int) []string {
	var keys []string
	for candidate := 0; len(keys) < n; candidate++ {
		key := fmt.Sprintf("%s-%d", prefix, candidate)
		if workerOf([]byte(key), workers) == worker {
			keys = append(keys, key)
		}
	}
	return keys
}

// pausedLog is the log of one partition whose reading a standing handler
// stops.
type pausedLog struct {
	written log
	// heldOffset is the offset of the message whose handler stands.
	heldOffset int
	// blocked is that message and every later one of its worker.
	blocked []item
}

// newPausedLog builds the log of a partition:
//
//   - before messages of the three other workers, at most two for each;
//   - the message whose handler stands;
//   - ten more messages of its worker, of three keys, with one message of
//     each other worker between the first of them: the queue of the standing
//     worker is full after three or four of its messages, and by then
//     messages that lie behind the standing one are processed;
//   - a tail of forty messages of all four workers, which is not read before
//     the standing message is finished.
//
// Another worker gets three messages at the most before the reading stops:
// its queue, of four places, never fills.
func newPausedLog(t *testing.T, name string, cfg ConsumerConfig, before int) pausedLog {
	t.Helper()
	if cfg.Workers != 4 || cfg.QueueSize != 4 || before > 6 {
		t.Fatalf("the log is built for 4 workers with queues of 4 and at most 6 messages before the standing one")
	}
	standing := name + "-standing"
	worker := workerOf([]byte(standing), cfg.Workers)

	var l pausedLog
	next := map[string]int{}
	add := func(key string) {
		next[key]++
		l.written = append(l.written, item{key, next[key]})
	}

	var others []string
	for w := range cfg.Workers {
		if w != worker {
			others = append(others, keysOfWorker(name+"-other", w, cfg.Workers, 1)...)
		}
	}
	for n := range before {
		add(others[n%len(others)])
	}

	l.heldOffset = len(l.written)
	add(standing)
	same := append([]string{standing}, keysOfWorker(name+"-same", worker, cfg.Workers, 2)...)
	for n := range 10 {
		add(same[n%len(same)])
		if n < len(others) {
			add(others[n])
		}
	}

	all := slices.Concat(others, same)
	for n := range 40 {
		add(all[n%len(all)])
	}

	l.blocked = l.written.behind(l.heldOffset, cfg.Workers)
	return l
}

func (l pausedLog) held() item { return l.written[l.heldOffset] }

func (l pausedLog) records(t *testing.T, topic string, partition int32) []*kgo.Record {
	t.Helper()
	records := make([]*kgo.Record, len(l.written))
	for n, i := range l.written {
		records[n] = eventRecord(t, topic, partition, i)
	}
	return records
}

// taken returns how many records of the partition the consumer has taken
// from Kafka: the offset after the last one. The partition is read from its
// start in these tests.
func (r *running) taken(t *testing.T, topic string, number int32) int {
	t.Helper()
	r.consumer.mu.Lock()
	p := r.consumer.partitions[topicPartition{topic, number}]
	r.consumer.mu.Unlock()
	if p == nil {
		t.Fatalf("the consumer does not hold %s/%d", topic, number)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.paused {
		t.Fatalf("the reading of %s/%d is not stopped", topic, number)
	}
	// What follows the first unfinished record stays in the list, processed
	// or not: its last entry is the last record taken.
	n := len(p.offsets.unfinished)
	if n == 0 {
		t.Fatalf("the consumer holds no unfinished record of %s/%d", topic, number)
	}
	return int(p.offsets.unfinished[n-1].offset) + 1
}

// checkAtRest fails the test unless the consumer stopped reading the
// partition where the queue of the standing worker filled, and returns how
// many records it has taken. That is with the fourth message of that worker
// behind the standing one when the worker had the standing message in its
// hands by then, and with the third when that message still lay in the
// queue.
func checkAtRest(t *testing.T, r *running, topic string, number int32, l pausedLog) int {
	t.Helper()
	taken := r.taken(t, topic, number)
	// Where the messages behind the standing one lie: blocked starts with
	// the standing message itself.
	size := r.consumer.cfg.QueueSize
	early := slices.Index(l.written, l.blocked[size-1]) + 1
	late := slices.Index(l.written, l.blocked[size]) + 1
	if taken != early && taken != late {
		t.Fatalf("the consumer has taken %d records of partition %d, want %d or %d: the standing message and a full queue behind it",
			taken, number, early, late)
	}
	return taken
}

// free returns the messages among the first taken of the log that no
// standing handler holds back.
func (l pausedLog) free(taken int) []item {
	return l.written[:taken].without(l.blocked)
}

// waitProcessedAfter waits until every message of want has been processed
// after the event of the test with the number after.
func waitProcessedAfter(t *testing.T, s *seen, want []item, after int64, what string) {
	t.Helper()
	missing := map[item]bool{}
	for _, i := range want {
		if order, processed := s.orderOf(i); !processed || order <= after {
			missing[i] = true
		}
	}
	for len(missing) > 0 {
		left := make([]item, 0, len(missing))
		for i := range missing {
			left = append(left, i)
		}
		got := receive(t, s.processed, fmt.Sprintf("%s; not processed yet: %s", what, describe(left)))
		if order, processed := s.orderOf(got); processed && order > after {
			delete(missing, got)
		}
	}
}

// A consumer stops while the reading of its partition is stopped by
// backpressure. What it had taken and not finished, in the hands of a worker
// and in the full queue, is not committed, and the consumer that follows
// processes all of it.
func TestStopOfAPausedPartitionLosesNothing(t *testing.T) {
	tests := []struct {
		name string
		// before is how many messages of other workers lie before the
		// message whose handler stands: the offset of that message.
		before int
	}{
		{name: "the first message of the partition stands: nothing is committed", before: 0},
		{name: "the messages before the standing one are committed", before: 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			topic := theStand.NewTopic(ctx, t, 1)
			cfg := testConfig(t, topic)
			cfg.Workers = 4
			cfg.QueueSize = 4
			cfg.HandlerTimeout = testTimeout // the standing message is not cut off

			l := newPausedLog(t, "player", cfg, tt.before)
			newWriter(t).write(ctx, t, l.records(t, topic, 0)...)
			held := l.held()

			// The first run: the handler never finishes the held message, and
			// the queue of its worker fills behind it.
			first := newSeen(len(l.written))
			consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
				i := itemOf(e)
				if i == held {
					<-ctx.Done()
					return ctx.Err()
				}
				first.note(i)
				return nil
			})
			receive(t, consumer.signals.paused, "the reading of the partition to be stopped by the full queue")
			taken := checkAtRest(t, consumer, topic, 0, l)
			// What the other workers were given, before the standing message
			// and behind it, is processed; the commit must not pass the
			// standing message for it.
			free := l.free(taken)
			if len(free) <= l.heldOffset {
				t.Fatalf("%d of the %d records taken are free to be processed, want some that lie behind the standing message at offset %d", len(free), taken, l.heldOffset)
			}
			first.waitFor(t, free, "before the stop")
			consumer.stop(t)

			for _, i := range l.blocked {
				if _, processed := first.orderOf(i); processed {
					t.Errorf("%s was processed before the stop: it stands behind the message that was being handled", i)
				}
			}
			committed, found := committedOffset(ctx, t, cfg.Group, topic, 0)
			switch {
			case l.heldOffset == 0 && found:
				t.Fatalf("the committed offset after the stop is %d, want none: the first message of the partition was not finished", committed)
			case l.heldOffset > 0 && (!found || committed != int64(l.heldOffset)):
				t.Fatalf("the committed offset after the stop is %d (committed at all: %t), want %d: the offset of the message that was not finished",
					committed, found, l.heldOffset)
			}

			// The restart: a new consumer of the same group, whose handler
			// finishes everything.
			second := newSeen(len(l.written))
			restarted := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
				second.note(itemOf(e))
				return nil
			})
			second.waitFor(t, l.written[l.heldOffset:], "after the restart")
			restarted.stop(t)

			for _, i := range l.written[:l.heldOffset] {
				if _, again := second.orderOf(i); again {
					t.Errorf("%s was processed again after the restart: it lies before the committed offset", i)
				}
			}
			if committed, _ := committedOffset(ctx, t, cfg.Group, topic, 0); committed != int64(len(l.written)) {
				t.Errorf("the committed offset in the end is %d, want %d: the end of the partition", committed, len(l.written))
			}
		})
	}
}

// A rebalance takes a paused partition away and a later one gives it back.
// The client remembers a paused partition for as long as it lives: a
// consumer that gave the partition up paused would hold it again and never
// read it.
//
// The first message of each of two partitions stands with whoever handles
// it. Consumer A comes to rest on both. Consumer B joins, gets one of them,
// reads it from its start, because nothing of it was committed, and comes to
// rest on the same message. B leaves, and A, let go, has to process every
// message of the partition that came back and of the one it kept.
func TestPausedPartitionThatComesBackIsReadAgain(t *testing.T) {
	ctx := testContext(t)
	const partitions = 2
	topic := theStand.NewTopic(ctx, t, partitions)
	cfg := testConfig(t, topic)
	cfg.Workers = 4
	cfg.QueueSize = 4
	cfg.HandlerTimeout = testTimeout // the standing messages are not cut off

	logs := map[int32]pausedLog{}
	held := map[item]bool{}
	var records []*kgo.Record
	for partition := range int32(partitions) {
		l := newPausedLog(t, fmt.Sprintf("p%d", partition), cfg, 0)
		logs[partition] = l
		held[l.held()] = true
		records = append(records, l.records(t, topic, partition)...)
	}
	newWriter(t).write(ctx, t, records...)

	// standing is the handler of a consumer that does not finish a held
	// message until the test lets it go, or its partition is taken away. A
	// nil release never lets go.
	standing := func(s *seen, release <-chan struct{}) func(context.Context, *wrapperspb.StringValue) error {
		return func(ctx context.Context, e *wrapperspb.StringValue) error {
			i := itemOf(e)
			if held[i] {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			s.note(i)
			return nil
		}
	}

	// A message of the partition that comes back can be processed by A
	// twice: before A gave the partition up and after it got it back.
	first := newSeen(2 * len(records))
	releaseA := make(chan struct{})
	consumerA := start(t, cfg, standing(first, releaseA))
	for range partitions {
		receive(t, consumerA.signals.assigned, "the first consumer to get both partitions")
	}
	for range partitions {
		receive(t, consumerA.signals.paused, "the reading of both partitions of the first consumer to be stopped")
	}
	for partition, l := range logs {
		checkAtRest(t, consumerA, topic, partition, l)
	}

	// B joins: the group takes one partition from A, paused as it is.
	second := newSeen(len(records))
	consumerB := start(t, cfg, standing(second, nil))
	revoked := receive(t, consumerA.signals.revoked, "the first consumer to give up a partition")
	moved, kept := revoked.partition, 1-revoked.partition
	if got := receive(t, consumerB.signals.assigned, "the second consumer to get the partition"); got.partition != moved {
		t.Fatalf("the second consumer got partition %d, the first one gave up partition %d", got.partition, moved)
	}
	// A committed nothing of it: its first message was never finished.
	if committed, found := committedOffset(ctx, t, cfg.Group, topic, moved); found {
		t.Fatalf("the first consumer committed the offset %d of partition %d when it gave it up, want none", committed, moved)
	}
	receive(t, consumerB.signals.paused, "the reading of the partition to be stopped with the second consumer too")
	checkAtRest(t, consumerB, topic, moved, logs[moved])

	// B leaves with the first message still unfinished: the partition comes
	// back to A, whose client had its reading stopped when A gave it up.
	consumerB.stop(t)
	if _, processed := second.orderOf(logs[moved].held()); processed {
		t.Errorf("the second consumer finished %s, which it was never let go of", logs[moved].held())
	}
	back := receive(t, consumerA.signals.assigned, "the first consumer to get the partition back")
	if back.partition != moved {
		t.Fatalf("the first consumer got partition %d back, want partition %d", back.partition, moved)
	}

	close(releaseA)
	waitProcessedAfter(t, first, logs[moved].written, back.order,
		fmt.Sprintf("the first consumer to process partition %d after it came back", moved))
	// Of the partition it kept, A processed a few messages before it was let
	// go and processes the rest now: each of them once.
	waitProcessedAfter(t, first, logs[kept].written, 0,
		fmt.Sprintf("the first consumer to process partition %d, which it kept", kept))
	consumerA.stop(t)

	for partition, l := range logs {
		if committed, _ := committedOffset(ctx, t, cfg.Group, topic, partition); committed != int64(len(l.written)) {
			t.Errorf("the committed offset of partition %d in the end is %d, want %d: the end of the partition", partition, committed, len(l.written))
		}
	}
}
