package kafkax

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// seen collects what the handler of one consumer has processed.
type seen struct {
	mu sync.Mutex
	// order is when each message was processed, the last time if it was
	// processed more than once: its number among the events of the test.
	order map[item]int64

	// processed gets every processed message.
	processed chan item
}

func newSeen(messages int) *seen {
	return &seen{order: map[item]int64{}, processed: make(chan item, messages)}
}

func (s *seen) note(i item) {
	s.mu.Lock()
	s.order[i] = eventOrder.Add(1)
	s.mu.Unlock()
	s.processed <- i
}

func (s *seen) orderOf(i item) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, found := s.order[i]
	return order, found
}

// waitFor receives processed messages until every one of want has come.
func (s *seen) waitFor(t *testing.T, want []item, what string) {
	t.Helper()
	missing := map[item]bool{}
	for _, i := range want {
		missing[i] = true
	}
	for len(missing) > 0 {
		left := make([]item, 0, len(missing))
		for i := range missing {
			left = append(left, i)
		}
		delete(missing, receive(t, s.processed, fmt.Sprintf("%s; not processed yet: %s", what, describe(left))))
	}
}

// log is the messages of one partition in the order they were written: the
// offset of a message is its place here.
type log []item

// behind returns the message at the offset held together with the messages
// that cannot be processed while it is being handled: the later ones of the
// same worker, which wait in its queue.
func (l log) behind(held int, workers int) []item {
	worker := workerOf([]byte(l[held].key), workers)
	blocked := []item{l[held]}
	for _, i := range l[held+1:] {
		if workerOf([]byte(i.key), workers) == worker {
			blocked = append(blocked, i)
		}
	}
	return blocked
}

// without returns the messages of l that are not in blocked.
func (l log) without(blocked []item) []item {
	skip := map[item]bool{}
	for _, i := range blocked {
		skip[i] = true
	}
	var rest []item
	for _, i := range l {
		if !skip[i] {
			rest = append(rest, i)
		}
	}
	return rest
}

// RM-0004 AC-06: a stop and a rebalance lose no message.
//
// In both cases a message is being handled, and unfinished, at the moment
// the partition is given up, while later messages of the partition, those
// of other workers, are already processed. The offset committed then is the
// offset of the unfinished message, so the next reader of the partition
// starts with it. A commit of the last processed offset instead would pass
// the unfinished message, and nobody would ever read it again.
func TestStopAndRebalanceLoseNothing(t *testing.T) {
	t.Run("stop in the middle of the stream", func(t *testing.T) {
		ctx := testContext(t)
		topic := theStand.NewTopic(ctx, t, 1)
		cfg := testConfig(t, topic)
		cfg.HandlerTimeout = testTimeout // the held message is not cut off

		const (
			keys   = 12
			perKey = 10
			// The message that is being handled when the consumer stops.
			heldOffset = 4
		)
		var written log
		var records []*kgo.Record
		for seq := 1; seq <= perKey; seq++ {
			for k := range keys {
				i := item{fmt.Sprintf("player-%d", k), seq}
				written = append(written, i)
				records = append(records, eventRecord(t, topic, 0, i))
			}
		}
		newWriter(t).write(ctx, t, records...)
		held := written[heldOffset]
		blocked := written.behind(heldOffset, cfg.Workers)

		// The first run: the handler never finishes the held message.
		first := newSeen(len(written))
		consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
			i := itemOf(e)
			if i == held {
				<-ctx.Done()
				return ctx.Err()
			}
			first.note(i)
			return nil
		})
		first.waitFor(t, written.without(blocked), "before the stop")
		consumer.stop(t)

		if len(consumer.consumer.partitions) != 0 {
			t.Errorf("the stopped consumer still holds %d partitions", len(consumer.consumer.partitions))
		}
		for _, i := range blocked {
			if _, processed := first.orderOf(i); processed {
				t.Errorf("%s was processed before the stop: it lies behind the message that was being handled", i)
			}
		}
		committed, found := committedOffset(ctx, t, cfg.Group, topic, 0)
		if !found || committed != heldOffset {
			t.Fatalf("the committed offset after the stop is %d (committed at all: %t), want %d: the offset of the message that was not finished",
				committed, found, heldOffset)
		}

		// The restart: a new consumer of the same group, whose handler
		// finishes everything.
		second := newSeen(len(written))
		restarted := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
			second.note(itemOf(e))
			return nil
		})
		// Everything from the committed offset on comes again: what was
		// not processed, and also what was, a second time.
		second.waitFor(t, written[heldOffset:], "after the restart")
		restarted.stop(t)

		for _, i := range written[:heldOffset] {
			if _, again := second.orderOf(i); again {
				t.Errorf("%s was processed again after the restart: it lies before the committed offset", i)
			}
		}
		if committed, _ := committedOffset(ctx, t, cfg.Group, topic, 0); committed != int64(len(written)) {
			t.Errorf("the committed offset in the end is %d, want %d: the end of the partition", committed, len(written))
		}
	})

	t.Run("a second consumer joins the group", func(t *testing.T) {
		ctx := testContext(t)
		const (
			partitions = 4
			keys       = 6 // of one partition
			perKey     = 5
			// The message of every partition that the first consumer is
			// handling, and does not finish, when the second one joins.
			heldOffset = 2
		)
		topic := theStand.NewTopic(ctx, t, partitions)
		cfg := testConfig(t, topic)
		cfg.HandlerTimeout = testTimeout // the held messages are not cut off

		written := map[int32]log{}
		partitionOf := map[item]int32{}
		var records []*kgo.Record
		for seq := 1; seq <= perKey; seq++ {
			for partition := range int32(partitions) {
				for k := range keys {
					i := item{fmt.Sprintf("p%d-player-%d", partition, k), seq}
					written[partition] = append(written[partition], i)
					partitionOf[i] = partition
					records = append(records, eventRecord(t, topic, partition, i))
				}
			}
		}
		newWriter(t).write(ctx, t, records...)

		held := map[item]bool{}
		var beforeTheJoin []item
		blocked := map[int32][]item{}
		for partition, l := range written {
			held[l[heldOffset]] = true
			blocked[partition] = l.behind(heldOffset, cfg.Workers)
			beforeTheJoin = append(beforeTheJoin, l.without(blocked[partition])...)
		}

		// The first consumer holds one message of every partition until
		// the test lets it go, or until the partition is taken away.
		first := newSeen(len(records))
		release := make(chan struct{})
		consumerA := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
			i := itemOf(e)
			if held[i] {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			first.note(i)
			return nil
		})
		for range partitions {
			receive(t, consumerA.signals.assigned, "the first consumer to get the partitions")
		}
		first.waitFor(t, beforeTheJoin, "before the second consumer joins")

		// The second consumer of the same group: the group takes two
		// partitions from the first one and gives them to it.
		second := newSeen(2 * len(records))
		consumerB := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
			second.note(itemOf(e))
			return nil
		})
		revokedAt := map[int32]int64{}
		for len(revokedAt) < partitions/2 {
			revoked := receive(t, consumerA.signals.revoked, "the first consumer to give up two partitions")
			revokedAt[revoked.partition] = revoked.order
		}
		for range partitions / 2 {
			assigned := receive(t, consumerB.signals.assigned, "the second consumer to get the two partitions")
			revoked, moved := revokedAt[assigned.partition]
			switch {
			case !moved:
				t.Errorf("the second consumer got partition %d, which the first one did not give up", assigned.partition)
			case assigned.order < revoked:
				t.Errorf("the second consumer got partition %d before the first one had given it up", assigned.partition)
			}
		}

		// The second consumer finishes what the first one left of the two
		// partitions; the first one, let go, finishes its own two.
		var leftToB, leftToA []item
		for partition, items := range blocked {
			if _, moved := revokedAt[partition]; moved {
				leftToB = append(leftToB, items...)
			} else {
				leftToA = append(leftToA, items...)
			}
		}
		second.waitFor(t, leftToB, "by the second consumer, after the rebalance")
		close(release)
		first.waitFor(t, leftToA, "by the first consumer, of the partitions it kept")
		consumerA.stop(t)
		consumerB.stop(t)

		for partition, revoked := range revokedAt {
			for offset, i := range written[partition] {
				// Given up means given up: the first consumer processed
				// nothing of the partition afterwards.
				if order, processed := first.orderOf(i); processed && order > revoked {
					t.Errorf("the first consumer processed %s after it had given up partition %d", i, partition)
				}
				// What the first consumer committed when it gave the
				// partition up is not read again.
				if _, again := second.orderOf(i); again && offset < heldOffset {
					t.Errorf("the second consumer processed %s again: it lies before the offset the first one committed", i)
				}
			}
		}
		for partition, l := range written {
			if committed, _ := committedOffset(ctx, t, cfg.Group, topic, partition); committed != int64(len(l)) {
				t.Errorf("the committed offset of partition %d in the end is %d, want %d: the end of the partition", partition, committed, len(l))
			}
		}
	})
}
