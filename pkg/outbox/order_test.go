package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

var errInjected = errors.New("the test broke this send")

// unreliable passes the batches of one relay on to Kafka and breaks some of
// the sends on the way. Which send is broken, and how, is decided by its
// number alone: the faults are the same in every run.
type unreliable struct {
	kafka *kafkax.Producer
	// stallAt is the number, from zero, of the send that stands still with
	// its batch until the test lets it go: long enough for the relay to
	// lose its lease to the other one.
	stallAt int
	// stalled is closed when that send has arrived, released when the test
	// lets it go.
	stalled  chan struct{}
	released chan struct{}
	letGo    sync.Once

	// calls is the number of sends so far. Only the goroutine of the relay
	// reads and writes it.
	calls int
	// whole counts the sends that went through untouched.
	whole atomic.Int64
}

func newUnreliable(kafka *kafkax.Producer, stallAt int) *unreliable {
	return &unreliable{kafka: kafka, stallAt: stallAt, stalled: make(chan struct{}), released: make(chan struct{})}
}

// release lets the send that stands still go on.
func (p *unreliable) release() {
	p.letGo.Do(func() { close(p.released) })
}

func (p *unreliable) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	call := p.calls
	p.calls++
	half := len(messages) / 2

	switch {
	case call == p.stallAt:
		// The relay holds a batch and does nothing, and its lease runs out.
		// The other relay takes over and sends that batch and more. Then
		// this one wakes up and writes what it holds: copies of events,
		// behind later events of the same keys. The deadline of its
		// iteration has long passed, which a send that was already on its
		// way to the broker would not know of.
		close(p.stalled)
		<-p.released
		return p.kafka.Send(context.WithoutCancel(ctx), messages)

	case call%5 == 1:
		// Kafka has the whole batch, and the relay is told that only half
		// of it is confirmed: the other half is sent again.
		if confirmed, err := p.kafka.Send(ctx, messages); err != nil {
			return confirmed, err
		}
		return half, errInjected

	case call%5 == 3:
		// Kafka has the first half of the batch and nothing of the rest.
		if confirmed, err := p.kafka.Send(ctx, messages[:half]); err != nil {
			return confirmed, err
		}
		return half, errInjected

	case call%7 == 5:
		// Nothing is written.
		return 0, errInjected
	}

	confirmed, err := p.kafka.Send(ctx, messages)
	if err == nil {
		p.whole.Add(1)
	}
	return confirmed, err
}

// RM-0004 AC-02: the events of one key are published in the order they were
// written in. Two relays work on one table, sends fail whole and in part,
// and each relay in its turn stands still until the other has taken over
// and then sends what it held: Kafka gets copies, but the first copy of
// every event of a key comes after the first copies of all earlier events
// of that key, and no event is missing.
func TestOrderWithinKey(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	const (
		writers       = 4
		keysPerWriter = 5
		perKey        = 200
		keys          = writers * keysPerWriter
		// stallAt lets a relay make several sends, broken ones among them,
		// before it stands still. The send before it is one that goes
		// through, so the batch the relay then holds is a whole one and not
		// the single event it reads after a send that failed.
		stallAt = 8
	)
	topic := theStand.NewTopic(ctx, t, 3)

	// The lease is as short as the configuration takes, so that a relay
	// standing still loses it within the test: a little longer than the
	// iteration and the two seconds of the mark. An iteration that takes
	// longer than its timeout on a slow machine fails and is tried again:
	// that makes copies and breaks nothing the test checks.
	cfg := relayConfig()
	cfg.IterationTimeout = time.Second
	cfg.LeaseTTL = 3100 * time.Millisecond
	a := newUnreliable(newProducer(t), stallAt)
	b := newUnreliable(newProducer(t), stallAt)
	relayA := startRelay(t, cfg, pool, a, io.Discard)
	relayB := startRelay(t, cfg, pool, b, io.Discard)
	// A relay still held at its stall when the test ends is let go, so that
	// it can be stopped.
	t.Cleanup(func() {
		a.release()
		b.release()
	})

	// A key belongs to one writer, and a writer commits one transaction
	// after another: the events of a key are written in the order of their
	// numbers, which is the caller's side of the contract.
	written := make(chan error, writers)
	for w := range writers {
		go func() {
			written <- writeEvents(ctx, pool, topic, w, keysPerWriter, perKey)
		}()
	}

	// Whichever relay has the lease reaches its stall first. The other one
	// takes the lease when it has run out and sends on from the head of the
	// queue, the batch the first one holds included; then the first one is
	// let go and writes that batch behind it.
	var first, second *unreliable
	select {
	case <-a.stalled:
		first, second = a, b
	case <-b.stalled:
		first, second = b, a
	case <-time.After(waitTimeout):
		t.Fatalf("waited %s for a relay to make its first %d sends", waitTimeout, stallAt)
	}
	eventually(t, "the second relay to take over and send", func() bool { return second.whole.Load() >= 2 })
	first.release()

	// And the other way round.
	receive(t, second.stalled, "the second relay to reach its stall")
	sentByFirst := first.whole.Load()
	eventually(t, "the first relay to take over again and send", func() bool { return first.whole.Load() >= sentByFirst+2 })
	second.release()

	for range writers {
		if err := receive(t, written, "the writers to finish"); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "every event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'pending'") == 0
	})
	relayA.stop(t)
	relayB.stop(t)

	// last is the number of the latest event of a key seen so far.
	last := map[string]int64{}
	copies := 0
	for _, record := range readTopic(ctx, t, topic) {
		var envelope commonv1.Envelope
		if err := proto.Unmarshal(record.Value, &envelope); err != nil {
			t.Fatalf("partition %d, offset %d: %v", record.Partition, record.Offset, err)
		}
		key, n := string(record.Key), envelope.GetEntityVersion()
		switch {
		case n <= last[key]:
			copies++
		case n == last[key]+1:
			last[key] = n
		default:
			t.Fatalf("key %s: event %d arrived when the last one before it was %d (partition %d, offset %d): an event was overtaken or lost",
				key, n, last[key], record.Partition, record.Offset)
		}
	}
	if len(last) != keys {
		t.Errorf("events of %d keys arrived, want %d", len(last), keys)
	}
	for key, n := range last {
		if n != perKey {
			t.Errorf("key %s: the events up to %d arrived, want all %d", key, n, perKey)
		}
	}
	if copies == 0 {
		t.Error("no event arrived twice: the test did not make two relays send the same events")
	}
}

// writeEvents writes the events of the keys of one writer: number 1 of
// every key in one transaction, then number 2 of every key in the next, and
// so on. The events are made from the last number to the first, so that the
// ids of a key fall as its numbers grow: a relay that sent by id would send
// every key backwards.
func writeEvents(ctx context.Context, pool *pgxpool.Pool, topic string, writer, keys, perKey int) error {
	made := make([][]outbox.Message, perKey+1)
	for n := perKey; n >= 1; n-- {
		for range keys {
			made[n] = append(made[n], outboxtest.NewEvent(int64(n)))
		}
	}
	for n := 1; n <= perKey; n++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		for k := range keys {
			event := outbox.Event{
				Topic:   topic,
				Key:     fmt.Sprintf("player-%d-%d", writer, k),
				Message: made[n][k],
			}
			if err := outbox.Add(ctx, tx, event); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// toChannel stands in for Kafka and hands the test every message it
// confirms, in the order it was given them.
type toChannel chan kafkax.Message

func (p toChannel) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	for _, message := range messages {
		p <- message
	}
	return len(messages), nil
}

// The contract with the caller, from both sides. The relay sends in the
// order of seq, and seq is taken at the insert, not at the commit. Two
// transactions that write events of one key keep the two orders the same
// only by taking one row lock before they write: without it the one that
// wrote second can commit first, and its event is sent first.
func TestOrderOfOneKeyNeedsTheLockOfTheCaller(t *testing.T) {
	tests := []struct {
		name string
		// lock: both transactions lock the row of the entity before they
		// write their event.
		lock bool
		// wantSent is the order Kafka gets the two events in, by their
		// numbers. The first transaction writes number 1, the second
		// number 2.
		wantSent []int64
	}{
		{
			name:     "under one row lock the events leave in the order of the changes",
			lock:     true,
			wantSent: []int64{1, 2},
		},
		{
			name:     "without a common lock the event that commits first leaves first, whatever its seq",
			lock:     false,
			wantSent: []int64{2, 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool := newPool(t)
			// What the service would lock: the row of the entity the events
			// are about.
			for _, statement := range []string{
				`CREATE TABLE entities (key text PRIMARY KEY)`,
				`INSERT INTO entities (key) VALUES ('player-1')`,
			} {
				if _, err := pool.Exec(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}

			kafka := make(toChannel, 2)
			startRelay(t, relayConfig(), pool, kafka, io.Discard)

			// The first transaction writes its event and stays open.
			first, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = first.Rollback(ctx) }()
			if tt.lock {
				if _, err := first.Exec(ctx, `SELECT FROM entities WHERE key = 'player-1' FOR UPDATE`); err != nil {
					t.Fatal(err)
				}
			}
			if err := outbox.Add(ctx, first, outbox.Event{Topic: "entities", Key: "player-1", Message: outboxtest.NewEvent(1)}); err != nil {
				t.Fatal(err)
			}

			// The second one does the same and commits.
			secondDone := make(chan error, 1)
			go func() {
				secondDone <- func() error {
					second, err := pool.Begin(ctx)
					if err != nil {
						return err
					}
					defer func() { _ = second.Rollback(ctx) }()
					if tt.lock {
						if _, err := second.Exec(ctx, `SELECT FROM entities WHERE key = 'player-1' FOR UPDATE`); err != nil {
							return err
						}
					}
					if err := outbox.Add(ctx, second, outbox.Event{Topic: "entities", Key: "player-1", Message: outboxtest.NewEvent(2)}); err != nil {
						return err
					}
					return second.Commit(ctx)
				}()
			}()

			var sent []int64
			if tt.lock {
				// The second transaction waits for the row, with its event
				// not written yet: it gets its seq after the first one has
				// committed.
				eventually(t, "the second transaction to wait for the row lock", func() bool {
					var waiting int
					err := pool.QueryRow(ctx,
						`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`,
					).Scan(&waiting)
					if err != nil {
						t.Fatal(err)
					}
					return waiting > 0
				})
			} else {
				// Nothing holds the second transaction back: it commits
				// while the first is open, and the relay sends its event.
				// The relay cannot know that an event with a smaller seq is
				// still to come.
				if err := receive(t, secondDone, "the second transaction to commit"); err != nil {
					t.Fatal(err)
				}
				secondDone = nil
				sent = append(sent, versionOf(t, receive(t, kafka, "the relay to send the committed event")))
			}

			if err := first.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if secondDone != nil {
				if err := receive(t, secondDone, "the second transaction to commit"); err != nil {
					t.Fatal(err)
				}
			}
			for len(sent) < 2 {
				sent = append(sent, versionOf(t, receive(t, kafka, "the relay to send the events")))
			}

			if !slices.Equal(sent, tt.wantSent) {
				t.Errorf("Kafka got the events %v, want %v", sent, tt.wantSent)
			}
			// The first transaction wrote first both times: by seq its
			// event is the earlier one, whichever was sent first.
			if bySeq := versionsBySeq(ctx, t, pool); !slices.Equal(bySeq, []int64{1, 2}) {
				t.Errorf("the events in the order of seq: %v, want [1 2]", bySeq)
			}
		})
	}
}

// versionOf returns the number a test gave the event of the message.
func versionOf(t *testing.T, message kafkax.Message) int64 {
	t.Helper()
	var envelope commonv1.Envelope
	if err := proto.Unmarshal(message.Payload, &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.GetEntityVersion()
}

// versionsBySeq returns the numbers of the events of the outbox in the order
// of their seq.
func versionsBySeq(ctx context.Context, t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT payload FROM outbox_events ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var versions []int64
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		versions = append(versions, versionOf(t, kafkax.Message{Payload: payload}))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return versions
}
