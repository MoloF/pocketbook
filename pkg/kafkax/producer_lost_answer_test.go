package kafkax

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// deafConn is a connection to the broker that stops hearing once the test
// says so. What the client writes still arrives, and the broker does what it
// is asked; its answers are read off the wire and thrown away. To the client
// that is a request whose answer never comes, until the deadline of the read
// or the close of the connection ends the wait.
type deafConn struct {
	net.Conn
	deaf <-chan struct{}
}

func (c deafConn) Read(p []byte) (int, error) {
	select {
	case <-c.deaf:
		scratch := make([]byte, 4096)
		for {
			if _, err := c.Conn.Read(scratch); err != nil {
				return 0, err
			}
		}
	default:
		return c.Conn.Read(p)
	}
}

// deafenedBy is the option of a client whose open connections stop hearing
// when the channel is closed. A connection the client opens after that
// hears: the broker is there, one answer was lost.
func deafenedBy(deaf <-chan struct{}) kgo.Opt {
	return kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		select {
		case <-deaf:
			return conn, nil
		default:
			return deafConn{Conn: conn, deaf: deaf}, nil
		}
	})
}

// What Send confirms is written. The hard case is a Send that ran out of
// time with its batch written and only the answer of the broker lost: the
// client fails the records and has to forget the sequence numbers it gave
// them. If it used the same numbers again, the broker would take the next
// batch of the same size for a repeat of the one it has, confirm it and
// write nothing: Send would report messages as confirmed that are in no
// topic. A relay would mark such events sent, and a consumer would move past
// a message it believes to be in the dead-letter topic.
func TestSendAfterALostAnswerConfirmsOnlyWhatIsWritten(t *testing.T) {
	const (
		deadline = 300 * time.Millisecond
		// The client waits for the answer to a produce request for the two of
		// these together, should the deadline of Send not end the wait.
		produceTimeout = 500 * time.Millisecond
		overhead       = 500 * time.Millisecond
	)

	tests := []struct {
		name string
		// forced: the client is one that cannot let go of a batch on its way
		// when the deadline comes, the producer's without the option that
		// lets a deadline end a request. Send then takes the records from
		// it by force, with the request still awaiting its answer.
		forced bool
		// lost are the numbers of the messages of the Send whose answer is
		// lost, next those of the Sends the caller makes after it.
		lost []int
		next [][]int
	}{
		{
			name: "one message, as a consumer writes to a dead-letter topic, then another one",
			lost: []int{1},
			next: [][]int{{2}},
		},
		{
			name: "a batch, then another batch of the same size",
			lost: []int{1, 2},
			next: [][]int{{3, 4}},
		},
		{
			name: "a batch, then its head alone and the rest with more, as a relay sends again",
			lost: []int{1, 2},
			next: [][]int{{1}, {2, 3, 4}},
		},
		{
			name:   "taken by force: one message, then another one",
			forced: true,
			lost:   []int{1},
			next:   [][]int{{2}},
		},
		{
			name:   "taken by force: a batch, then another batch of the same size",
			forced: true,
			lost:   []int{1, 2},
			next:   [][]int{{3, 4}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			topic := theStand.NewTopic(ctx, t, 1)

			const key = "player-1"
			messages := func(seqs []int) []Message {
				batch := make([]Message, len(seqs))
				for n, seq := range seqs {
					batch[n] = Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
				}
				return batch
			}

			deaf := make(chan struct{})
			lossy := []kgo.Opt{deafenedBy(deaf), kgo.ProduceRequestTimeout(produceTimeout), kgo.RequestTimeoutOverhead(overhead)}
			var producer *Producer
			if tt.forced {
				client, err := kgo.NewClient(append([]kgo.Opt{
					kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
					kgo.RequiredAcks(kgo.AllISRAcks()),
					kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
					kgo.ManualFlushing(),
				}, lossy...)...)
				if err != nil {
					t.Fatal(err)
				}
				producer = &Producer{client: client, sending: NewTurns(1)}
			} else {
				var err error
				if producer, err = newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, lossy...); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(producer.Close)

			// The client has its connections and its producer id before the
			// answer is lost.
			if confirmed, err := producer.Send(ctx, messages([]int{0})); err != nil || confirmed != 1 {
				t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
			}
			want := []int{0}

			close(deaf)
			sendCtx, cancel := context.WithTimeout(ctx, deadline)
			defer cancel()
			if confirmed, err := producer.Send(sendCtx, messages(tt.lost)); !errors.Is(err, context.DeadlineExceeded) || confirmed != 0 {
				t.Fatalf("the Send whose answer is lost = %d, %v; want 0 and the deadline", confirmed, err)
			}
			// The broker was asked and did write: what was lost is the answer.
			want = append(want, tt.lost...)
			if got := recordsIn(ctx, t, topic); got != int64(len(want)) {
				t.Fatalf("the topic holds %d records after the Send that ran out of time, want %d: the test did not lose an answer, it lost the request",
					got, len(want))
			}

			for _, seqs := range tt.next {
				confirmed, err := producer.Send(ctx, messages(seqs))
				if err != nil || confirmed != len(seqs) {
					t.Fatalf("Send of the messages %v after the lost answer = %d, %v; want %d, nil", seqs, confirmed, err, len(seqs))
				}
				want = append(want, seqs...)
			}

			// Every message Send confirmed is in the topic, behind what was
			// there before it, the batch whose answer was lost included.
			held := recordsIn(ctx, t, topic)
			var got []int
			for _, record := range readAll(ctx, t, topic, int(held)) {
				var i item
				if err := decode(record.Value, &i); err != nil {
					t.Fatalf("offset %d: %v", record.Offset, err)
				}
				got = append(got, i.seq)
			}
			if !slices.Equal(got, want) {
				t.Errorf("the topic holds the messages %v, want %v: Send confirmed a message the broker did not write, or one was written out of its turn", got, want)
			}
		})
	}
}
