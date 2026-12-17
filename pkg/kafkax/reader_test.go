package kafkax

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The reader is tested against the broker of the package: its group, its
// start and the ends it reads to are what Kafka says they are.

func TestReaderConfig(t *testing.T) {
	valid := ReaderConfig{Brokers: []string{"localhost:9092"}, Topics: []string{"line.odds"}, GroupPrefix: "wallet-line-", LeaveTimeout: time.Second}
	tests := []struct {
		name      string
		change    func(*ReaderConfig)
		wantInErr string
	}{
		{name: "valid", change: func(*ReaderConfig) {}},
		{name: "no brokers", change: func(c *ReaderConfig) { c.Brokers = nil }, wantInErr: "brokers"},
		{name: "no topics", change: func(c *ReaderConfig) { c.Topics = nil }, wantInErr: "topics"},
		{name: "no group prefix", change: func(c *ReaderConfig) { c.GroupPrefix = "" }, wantInErr: "group prefix"},
		{name: "an unknown start", change: func(c *ReaderConfig) { c.From = FromEnds + 1 }, wantInErr: "neither FromStart nor FromEnds"},
		{name: "no time to leave", change: func(c *ReaderConfig) { c.LeaveTimeout = 0 }, wantInErr: "leave timeout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)
			err := cfg.Validate()
			if tt.wantInErr == "" && err != nil {
				t.Fatalf("Validate = %v, want nil", err)
			}
			if tt.wantInErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantInErr)) {
				t.Fatalf("Validate = %v, want an error about %s", err, tt.wantInErr)
			}
		})
	}
}

// A fetch brings a quarter MiB at most, across all partitions and from each
// one; a copy read from the start gets the control records, which move its
// position.
func TestReader_options(t *testing.T) {
	for _, tt := range []struct {
		from        From
		wantControl bool
	}{
		{from: FromStart, wantControl: true},
		{from: FromEnds, wantControl: false},
	} {
		r := newTestReader(t, tt.from, "not-read")
		for _, want := range []struct {
			name string
			opt  any
			want any
		}{
			{"FetchMaxBytes", kgo.FetchMaxBytes, int32(256 << 10)},
			{"FetchMaxPartitionBytes", kgo.FetchMaxPartitionBytes, int32(256 << 10)},
			{"KeepControlRecords", kgo.KeepControlRecords, tt.wantControl},
			{"DisableAutoCommit", kgo.DisableAutoCommit, true},
		} {
			if got := r.client.OptValue(want.opt); got != want.want {
				t.Errorf("%s of a reader from %d = %v, want %v", want.name, tt.from, got, want.want)
			}
		}
	}
}

// A copy read from the start ends at the ends the partitions had when the
// reader took them: every record before them is handed on in the order of
// its partition, an empty partition is not waited for, and nothing is
// committed.
func TestReader_readToEnds(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 3)
	w := newWriter(t)
	w.write(ctx, t,
		eventRecord(t, topic, 0, item{"a", 1}), eventRecord(t, topic, 1, item{"b", 1}),
		eventRecord(t, topic, 0, item{"a", 2}), eventRecord(t, topic, 0, item{"a", 3}))

	r := newTestReader(t, FromStart, topic)
	var got []item
	err := r.ReadToEnds(ctx, func(fetches kgo.Fetches) {
		fetches.EachRecord(func(record *kgo.Record) {
			var i item
			if err := decode(record.Value, &i); err != nil {
				t.Errorf("record %d of partition %d: %v", record.Offset, record.Partition, err)
			}
			got = append(got, i)
		})
	})
	if err != nil {
		t.Fatalf("ReadToEnds = %v, want nil", err)
	}

	var ofA []item
	for _, i := range got {
		if i.key == "a" {
			ofA = append(ofA, i)
		}
	}
	if len(got) != 4 || !slices.Equal(ofA, []item{{"a", 1}, {"a", 2}, {"a", 3}}) {
		t.Errorf("the reader handed on %v, want the four records, those of a in their order", got)
	}
	for partition := range int32(3) {
		if offset, found := committedOffset(ctx, t, r.group, topic, partition); found {
			t.Errorf("the group committed %d in partition %d, want nothing", offset, partition)
		}
	}
}

// A transaction ends its partition with a control record: the reading ends
// there too, by the position of the reader, and the control record is
// handed on as any record.
func TestReader_controlRecord(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	writer, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.TransactionalID("kafkax-test-"+uuid.Must(uuid.NewV7()).String()), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := writer.ProduceSync(ctx, eventRecord(t, topic, 0, item{"a", 1})).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := writer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	// The coordinator writes the marker of the commit a moment after the
	// commit has returned.
	standtest.Eventually(t, waitTimeout, "the marker of the commit", func() bool { return recordsIn(ctx, t, topic) == 2 })

	r := newTestReader(t, FromStart, topic)
	readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var control int
	if err := r.ReadToEnds(readCtx, func(fetches kgo.Fetches) {
		fetches.EachRecord(func(record *kgo.Record) {
			if record.Attrs.IsControl() {
				control++
			}
		})
	}); err != nil {
		t.Fatalf("ReadToEnds = %v, want the reading to end at the control record", err)
	}
	if control != 1 {
		t.Errorf("the reader handed on %d control records, want 1", control)
	}
}

// A reader from the ends reads what is written after Ends returned, however
// long its group takes to join, and nothing written before.
func TestReader_fromEnds(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 2)
	w := newWriter(t)
	w.write(ctx, t, eventRecord(t, topic, 0, item{"before", 1}), eventRecord(t, topic, 1, item{"before", 2}))

	r := newTestReader(t, FromEnds, topic)
	if _, err := r.Ends(ctx); err != nil {
		t.Fatal(err)
	}
	w.write(ctx, t, eventRecord(t, topic, 1, item{"after", 1}))

	got := make(chan item, 4)
	runCtx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	running.Go(func() {
		r.Run(runCtx, func(fetches kgo.Fetches) {
			fetches.EachRecord(func(record *kgo.Record) {
				var i item
				_ = decode(record.Value, &i)
				got <- i
			})
		})
	})
	defer func() {
		stop()
		running.Wait()
	}()

	select {
	case i := <-got:
		if i != (item{"after", 1}) {
			t.Fatalf("the reader handed on %v first, want after/1: what came before the ends is not read", i)
		}
	case <-time.After(waitTimeout):
		t.Fatal("the record written after the ends were taken is not read")
	}
}

// A record the service cannot use goes to the dead-letter topic of its topic
// as it came, with the reason in one more header.
func TestReader_deadLetter(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 1)
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, item{"a", 1}))

	r := newTestReader(t, FromStart, topic)
	var read *kgo.Record
	if err := r.ReadToEnds(ctx, func(fetches kgo.Fetches) { fetches.EachRecord(func(record *kgo.Record) { read = record }) }); err != nil {
		t.Fatal(err)
	}
	if err := r.DeadLetter(ctx, read, "no state of the line"); err != nil {
		t.Fatalf("DeadLetter = %v, want nil", err)
	}

	dead := readAll(ctx, t, topic+DLQSuffix, 1)[0]
	if string(dead.Key) != "a" || !slices.Equal(dead.Value, read.Value) {
		t.Errorf("the dead letter has the key %q and %d bytes, want the record's", dead.Key, len(dead.Value))
	}
	for name, want := range map[string]string{HeaderEventType: stringEvent, HeaderDLQReason: "no state of the line"} {
		if got := Header(dead, name); got != want {
			t.Errorf("the header %s of the dead letter is %q, want %q", name, got, want)
		}
	}
}

// A topic that is not there yet is asked for again until it is, and the
// reading then goes on.
func TestReader_topicLater(t *testing.T) {
	ctx := testContext(t)
	topic := "kafkax-later-" + uuid.Must(uuid.NewV7()).String()
	log := &lockedBuffer{}
	r := newTestReaderLogged(t, FromStart, topic, slog.New(slog.NewJSONHandler(log, nil)))

	read := make(chan error, 1)
	go func() { read <- r.ReadToEnds(ctx, func(kgo.Fetches) {}) }()
	standtest.Eventually(t, waitTimeout, "the reader to say the ends are not known", func() bool {
		return strings.Contains(log.String(), "the ends of the partitions are not known yet")
	})
	theStand.CreateTopic(ctx, t, topic, 1)
	select {
	case err := <-read:
		if err != nil {
			t.Errorf("ReadToEnds = %v, want nil once the topic is there", err)
		}
	case <-time.After(waitTimeout):
		t.Fatal("the reader is still waiting after the topic was made")
	}
}

// A reader from the ends whose reading never began holds its partitions
// back; leaving the group lets them go at once.
func TestReader_closeUnread(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 2)
	r, err := NewReader(ReaderConfig{
		Brokers: theStand.KafkaBrokers(t), Topics: []string{topic}, GroupPrefix: "kafkax-test-", From: FromEnds, LeaveTimeout: 10 * time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Ends(ctx); err != nil {
		t.Fatal(err)
	}
	standtest.Eventually(t, waitTimeout, "the group to take its partitions", func() bool {
		groups, err := admin(t).DescribeGroups(ctx, r.group)
		return err == nil && groups[r.group].State == "Stable"
	})

	started := time.Now()
	r.Close()
	if took := time.Since(started); took > 5*time.Second {
		t.Errorf("Close took %s with the partitions held back, want it well within the 10s to leave", took)
	}
}

func TestReader_cancel(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	r := newTestReader(t, FromStart, "kafkax-never-"+uuid.Must(uuid.NewV7()).String())
	cancel()
	if err := r.ReadToEnds(ctx, func(kgo.Fetches) {}); !errors.Is(err, context.Canceled) {
		t.Errorf("ReadToEnds = %v, want %v", err, context.Canceled)
	}
}

func TestBackoff_wait(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name  string
		ctx   context.Context
		pause time.Duration
		want  bool
	}{
		{name: "the pause runs out", ctx: context.Background(), pause: time.Millisecond, want: true},
		{name: "the context ends first", ctx: cancelled, pause: time.Hour, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NewBackoff(tt.pause, tt.pause, 0).Wait(tt.ctx); got != tt.want {
				t.Errorf("Wait = %t, want %t", got, tt.want)
			}
		})
	}
}

func newTestReader(t *testing.T, from From, topic string) *Reader {
	t.Helper()
	return newTestReaderLogged(t, from, topic, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newTestReaderLogged(t *testing.T, from From, topic string, logger *slog.Logger) *Reader {
	t.Helper()
	r, err := NewReader(ReaderConfig{
		Brokers: theStand.KafkaBrokers(t), Topics: []string{topic}, GroupPrefix: "kafkax-test-", From: from, LeaveTimeout: 5 * time.Second,
	}, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}
