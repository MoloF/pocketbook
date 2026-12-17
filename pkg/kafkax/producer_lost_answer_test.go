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
// that is a request whose answer never comes, until the read's deadline or
// the connection's close ends the wait.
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

// deafenedBy is a client option: the open connections stop hearing once the
// channel is closed. A connection opened after that hears: the broker is
// there, one answer was lost.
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

// stubbornProducer is a producer whose client cannot let go of a batch on
// its way when the deadline comes: it has the producer's options but the one
// that lets a deadline end a request.
func stubbornProducer(t *testing.T, opts ...kgo.Opt) *Producer {
	t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ManualFlushing(),
	}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return &Producer{client: client, sending: NewTurns(1)}
}

// The Send whose answer is lost has lostDeadline. The client waits for a
// produce answer for lostProduceTimeout and lostOverhead together, should
// the deadline not end the wait.
const (
	lostDeadline       = 300 * time.Millisecond
	lostProduceTimeout = 500 * time.Millisecond
	lostOverhead       = 500 * time.Millisecond
)

// lossyProducer returns a producer whose open connections stop hearing once
// deaf is closed; with forced, its client is a stubborn one.
func lossyProducer(t *testing.T, forced bool, deaf <-chan struct{}) *Producer {
	t.Helper()
	lossy := []kgo.Opt{deafenedBy(deaf), kgo.ProduceRequestTimeout(lostProduceTimeout), kgo.RequestTimeoutOverhead(lostOverhead)}
	if forced {
		return stubbornProducer(t, lossy...)
	}
	producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, lossy...)
	if err != nil {
		t.Fatal(err)
	}
	return producer
}

// What Send confirms is written. The hard case is a Send that ran out of
// time with its batch written and only the broker's answer lost: the client
// fails the records and has to forget the sequence numbers it gave them. If
// it used the same numbers again, the broker would take the next batch of
// the same size for a repeat of the one it has, confirm it and write
// nothing: Send would report messages as confirmed that are in no topic. A
// relay would mark such events sent, and a consumer would move past a
// message it believes to be in the dead-letter topic.
func TestSend_lostAnswer(t *testing.T) {
	tests := []struct {
		name string
		// forced: the client cannot let go of a batch on its way when the
		// deadline comes, so Send takes the records from it by force, with
		// the request still awaiting its answer.
		forced bool
		// lost numbers the messages of the Send whose answer is lost; next,
		// those of the caller's later Sends.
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
		t.Run(tt.name, func(t *testing.T) { sendLostAnswer(t, tt.forced, tt.lost, tt.next) })
	}
}

func sendLostAnswer(t *testing.T, forced bool, lost []int, next [][]int) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	const key = "player-1"

	deaf := make(chan struct{})
	producer := lossyProducer(t, forced, deaf)
	t.Cleanup(producer.Close)

	// The client has its connections and its producer id before the answer
	// is lost.
	if confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, 0)); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}
	want := []int{0}

	close(deaf)
	sendCtx, cancel := context.WithTimeout(ctx, lostDeadline)
	defer cancel()
	if confirmed, err := producer.Send(sendCtx, messagesOf(t, topic, key, lost...)); !errors.Is(err, context.DeadlineExceeded) || confirmed != 0 {
		t.Fatalf("the Send whose answer is lost = %d, %v; want 0 and the deadline", confirmed, err)
	}
	// The broker was asked and did write: what was lost is the answer.
	want = append(want, lost...)
	if got := recordsIn(ctx, t, topic); got != int64(len(want)) {
		t.Fatalf("the topic holds %d records after the Send that ran out of time, want %d: the test did not lose an answer, it lost the request",
			got, len(want))
	}

	for _, seqs := range next {
		confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, seqs...))
		if err != nil || confirmed != len(seqs) {
			t.Fatalf("Send of the messages %v after the lost answer = %d, %v; want %d, nil", seqs, confirmed, err, len(seqs))
		}
		want = append(want, seqs...)
	}

	// Every message Send confirmed is in the topic, behind what was there
	// before it, the batch whose answer was lost included.
	if got := seqsIn(ctx, t, topic); !slices.Equal(got, want) {
		t.Errorf("the topic holds the messages %v, want %v: Send confirmed a message the broker did not write, or one was written out of its turn", got, want)
	}
}
