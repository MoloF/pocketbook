package kafkax

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The other tests of the package run without an account against the
// stand's broker, which speaks PLAINTEXT. These run against a broker that
// lets a client in only by SCRAM-SHA-512: with the account every client of
// the package works, and without it every one gives up by its deadline.

// refusedWithin is the deadline a client without the account gets, and
// refusedLate how much later than it the client may be back.
const (
	refusedWithin = 5 * time.Second
	refusedLate   = 3 * time.Second
)

// An account is a username with a password, or neither; every configuration
// that takes one refuses half of it.
func TestSASL_validate(t *testing.T) {
	brokers := []string{"localhost:9092"}
	for _, tt := range []struct {
		name    string
		sasl    SASL
		wantErr bool
	}{
		{name: "no account", sasl: SASL{}},
		{name: "an account", sasl: SASL{Username: "wallet", Password: "secret"}},
		{name: "a username alone", sasl: SASL{Username: "wallet"}, wantErr: true},
		{name: "a password alone", sasl: SASL{Password: "secret"}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			consumer := DefaultConsumerConfig()
			consumer.Brokers, consumer.SASL, consumer.Group, consumer.Topics = brokers, tt.sasl, "wallet-player", []string{"player.events"}
			reader := ReaderConfig{Brokers: brokers, SASL: tt.sasl, Topics: []string{"line.odds"}, GroupPrefix: "wallet-line-", LeaveTimeout: time.Second}
			for what, err := range map[string]error{
				"SASL":           tt.sasl.Validate(),
				"ProducerConfig": ProducerConfig{Brokers: brokers, SASL: tt.sasl}.Validate(),
				"ConsumerConfig": consumer.Validate(),
				"ReaderConfig":   reader.Validate(),
			} {
				if (err != nil) != tt.wantErr {
					t.Errorf("%s.Validate = %v, want an error: %t", what, err, tt.wantErr)
				}
			}
		})
	}

	t.Run("the dead letters refuse half an account before they connect", func(t *testing.T) {
		half := SASL{Username: "wallet"}
		if _, err := ListDeadLetters(testContext(t), brokers, half, "bet.events.dlq"); err == nil {
			t.Error("ListDeadLetters took a username without a password")
		}
		if _, err := Replay(testContext(t), brokers, half, "bet.events.dlq", ReplaySelection{All: true}); err == nil {
			t.Error("Replay took a username without a password")
		}
	})
}

// No account leaves a client's options as they were; an account adds
// SCRAM-SHA-512 to the client of the producer and of the reader.
func TestSASL_clientOptions(t *testing.T) {
	account := SASL{Username: "wallet", Password: "secret"}
	if options := (SASL{}).options(); options != nil {
		t.Errorf("no account gives %d options, want none", len(options))
	}
	for _, tt := range []struct {
		name string
		sasl SASL
		want []string
	}{
		{name: "no account", sasl: SASL{}, want: nil},
		{name: "an account", sasl: account, want: []string{"SCRAM-SHA-512"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			producer, err := NewProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t), SASL: tt.sasl})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(producer.Close)
			if got := mechanisms(producer.client); !slices.Equal(got, tt.want) {
				t.Errorf("the producer signs in by %v, want %v", got, tt.want)
			}

			reader, err := NewReader(ReaderConfig{
				Brokers: theStand.KafkaBrokers(t), SASL: tt.sasl, Topics: []string{"not-read"},
				GroupPrefix: "kafkax-test-", From: FromStart, LeaveTimeout: time.Second,
			}, discard())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(reader.Close)
			if got := mechanisms(reader.client); !slices.Equal(got, tt.want) {
				t.Errorf("the reader signs in by %v, want %v", got, tt.want)
			}
		})
	}
}

// One broker that lets a client in only by SCRAM-SHA-512, for both: the
// clients with the account, and those turned away.
func TestSASL_broker(t *testing.T) {
	broker := standtest.StartSCRAMKafka(t)
	t.Run("signed in", func(t *testing.T) { signedIn(t, broker) })
	t.Run("refused", func(t *testing.T) { refusedClients(t, broker) })
}

// With the account the producer, the reader, the consumer and its
// dead-letter topic, the list of dead letters and their replay work as they
// do on the stand's broker.
func signedIn(t *testing.T, broker *standtest.SCRAMKafka) {
	ctx := testContext(t)
	account := SASL{Username: broker.Username, Password: broker.Password}

	t.Run("the producer writes", func(t *testing.T) {
		topic := "signed-in-producer"
		broker.NewTopic(ctx, t, topic, 1)
		producer, err := NewProducer(ProducerConfig{Brokers: broker.Brokers, SASL: account})
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()
		if sent, err := producer.Send(ctx, messagesOf(t, topic, "a", 1, 2, 3)); err != nil || sent != 3 {
			t.Fatalf("Send = %d, %v; want 3, nil", sent, err)
		}
		if got := scramItems(ctx, t, broker, topic, 3); !slices.Equal(got, []item{{"a", 1}, {"a", 2}, {"a", 3}}) {
			t.Errorf("the topic holds %v, want a/1, a/2 and a/3", got)
		}
	})

	t.Run("the reader reads", func(t *testing.T) {
		topic := "signed-in-reader"
		broker.NewTopic(ctx, t, topic, 1)
		scramWrite(ctx, t, broker, eventRecord(t, topic, 0, item{"b", 1}), eventRecord(t, topic, 0, item{"b", 2}))
		reader, err := NewReader(ReaderConfig{
			Brokers: broker.Brokers, SASL: account, Topics: []string{topic},
			GroupPrefix: "kafkax-test-", From: FromStart, LeaveTimeout: 5 * time.Second,
		}, discard())
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		var got []item
		err = reader.ReadToEnds(ctx, func(fetches kgo.Fetches) {
			fetches.EachRecord(func(record *kgo.Record) {
				var i item
				if err := decode(record.Value, &i); err == nil {
					got = append(got, i)
				}
			})
		})
		if err != nil || !slices.Equal(got, []item{{"b", 1}, {"b", 2}}) {
			t.Errorf("ReadToEnds = %v and handed on %v, want nil and b/1, b/2", err, got)
		}
	})

	t.Run("the consumer processes, and its dead letter is listed and replayed", func(t *testing.T) {
		topic := "signed-in-consumer"
		broker.NewTopic(ctx, t, topic, 1)
		broker.NewTopic(ctx, t, topic+DLQSuffix, 1)
		// One key: its second message is processed only once the first is
		// in the dead-letter topic.
		scramWrite(ctx, t, broker, eventRecord(t, topic, 0, item{"d", 1}), eventRecord(t, topic, 0, item{"d", 2}))

		processed := make(chan item, 2)
		cfg := testConfig(t, topic)
		cfg.Brokers, cfg.SASL = broker.Brokers, account
		consumer := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
			if i := itemOf(e); i.seq != 1 {
				processed <- i
				return nil
			}
			return Permanent(errors.New("never processed"))
		})
		if got := receive(t, processed, "the second message"); got != (item{"d", 2}) {
			t.Errorf("processed %v, want d/2", got)
		}
		consumer.stop(t)

		letters, err := ListDeadLetters(ctx, broker.Brokers, account, topic+DLQSuffix)
		if err != nil || len(letters) != 1 || letters[0].SourceOffset != "0" {
			t.Fatalf("ListDeadLetters = %+v, %v; want the first message of d", letters, err)
		}
		sent, err := Replay(ctx, broker.Brokers, account, topic+DLQSuffix, ReplaySelection{All: true})
		if err != nil || len(sent) != 1 {
			t.Fatalf("Replay = %+v, %v; want the first message of d sent back", sent, err)
		}
		if got := scramItems(ctx, t, broker, topic, 3); !slices.Equal(got, []item{{"d", 1}, {"d", 2}, {"d", 1}}) {
			t.Errorf("after the replay the topic holds %v, want d/1, d/2 and d/1 again", got)
		}
	})
}

// A client that has no account, or a wrong password, is turned away: each
// one gives up by its deadline with an error, and none hangs.
func refusedClients(t *testing.T, broker *standtest.SCRAMKafka) {
	ctx := testContext(t)
	topic := "refused"
	broker.NewTopic(ctx, t, topic, 1)
	broker.NewTopic(ctx, t, topic+DLQSuffix, 1)
	scramWrite(ctx, t, broker, eventRecord(t, topic, 0, item{"c", 1}))
	scramWrite(ctx, t, broker, eventRecord(t, topic+DLQSuffix, 0, item{"c", 1}))

	for _, tt := range []struct {
		name string
		sasl SASL
	}{
		{name: "no account", sasl: SASL{}},
		{name: "a wrong password", sasl: SASL{Username: broker.Username, Password: "wrong"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			producer, err := NewProducer(ProducerConfig{Brokers: broker.Brokers, SASL: tt.sasl})
			if err != nil {
				t.Fatal(err)
			}
			defer producer.Close()
			refused(t, "Send", func(ctx context.Context) error {
				_, err := producer.Send(ctx, messagesOf(t, topic, "c", 2))
				return err
			})

			reader, err := NewReader(ReaderConfig{
				Brokers: broker.Brokers, SASL: tt.sasl, Topics: []string{topic},
				GroupPrefix: "kafkax-test-", From: FromStart, LeaveTimeout: time.Second,
			}, discard())
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			refused(t, "Ends", func(ctx context.Context) error {
				_, err := reader.Ends(ctx)
				return err
			})

			refused(t, "ListDeadLetters", func(ctx context.Context) error {
				_, err := ListDeadLetters(ctx, broker.Brokers, tt.sasl, topic+DLQSuffix)
				return err
			})

			// The consumer has no deadline of its own: it never joins its
			// group, and it stops when asked, as it does with Kafka away.
			cfg := testConfig(t, topic)
			cfg.Brokers, cfg.SASL = broker.Brokers, tt.sasl
			consumer := start(t, cfg, func(context.Context, *wrapperspb.StringValue) error {
				t.Error("a consumer turned away processed a message")
				return nil
			})
			select {
			case event := <-consumer.signals.assigned:
				t.Errorf("a consumer turned away got partition %d of %s", event.partition, event.topic)
			case <-time.After(refusedWithin):
			}
			stopping := time.Now()
			consumer.stop(t)
			if took := time.Since(stopping); took > cfg.CommitTimeout+refusedLate {
				t.Errorf("the consumer took %s to stop, want at most %s", took, cfg.CommitTimeout+refusedLate)
			}
		})
	}
}

// refused runs call with refusedWithin and fails the test unless it returns
// an error, by refusedLate after that at most.
func refused(t *testing.T, what string, call func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(testContext(t), refusedWithin)
	defer cancel()
	began := time.Now()
	err := call(ctx)
	took := time.Since(began)
	if err == nil {
		t.Errorf("%s returned no error", what)
	}
	if took > refusedWithin+refusedLate {
		t.Errorf("%s returned after %s, want by %s", what, took, refusedWithin+refusedLate)
	}
}

// mechanisms returns the names of the SASL mechanisms the client signs in
// by.
func mechanisms(client *kgo.Client) []string {
	var names []string
	for _, mechanism := range client.OptValue(kgo.SASL).([]sasl.Mechanism) {
		names = append(names, mechanism.Name())
	}
	return names
}

// scramWrite writes the records to the SCRAM broker with a client of the
// test's own: what is under test must not write what it then reads.
func scramWrite(ctx context.Context, t *testing.T, broker *standtest.SCRAMKafka, records ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(append(broker.ClientOptions(), kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("write the test messages: %v", err)
	}
}

// scramItems reads the topic of the SCRAM broker from its start until it
// has want records, with a client of the test's own, and returns their
// items in the order read.
func scramItems(ctx context.Context, t *testing.T, broker *standtest.SCRAMKafka, topic string, want int) []item {
	t.Helper()
	client, err := kgo.NewClient(append(broker.ClientOptions(),
		kgo.ConsumeTopics(topic), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(100*time.Millisecond))...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	var items []item
	for len(items) < want {
		fetches := client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("read %s: %d of %d records before the deadline", topic, len(items), want)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			var i item
			if err := decode(record.Value, &i); err != nil {
				t.Errorf("offset %d of %s: %v", record.Offset, topic, err)
			}
			items = append(items, i)
		})
	}
	return items
}

// discard is a logger that writes nowhere.
func discard() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
