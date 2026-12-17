package kafkax

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestPermanent(t *testing.T) {
	broken := errors.New("stake is negative")

	tests := []struct {
		name          string
		err           error
		wantPermanent bool
	}{
		{name: "marked", err: Permanent(broken), wantPermanent: true},
		{name: "marked and then wrapped", err: fmt.Errorf("apply the event: %w", Permanent(broken)), wantPermanent: true},
		{name: "not marked", err: broken},
		{name: "a deadline", err: context.DeadlineExceeded},
		{name: "no error", err: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isPermanent(tt.err); got != tt.wantPermanent {
				t.Errorf("isPermanent = %t, want %t", got, tt.wantPermanent)
			}
		})
	}

	t.Run("keeps the error it marks", func(t *testing.T) {
		err := Permanent(broken)
		if !errors.Is(err, broken) {
			t.Error("errors.Is does not find the marked error")
		}
		if err.Error() != broken.Error() {
			t.Errorf("text = %q, want %q", err.Error(), broken.Error())
		}
	})
	t.Run("nil stays nil", func(t *testing.T) {
		if err := Permanent(nil); err != nil {
			t.Errorf("Permanent(nil) = %v, want nil", err)
		}
	})
}

func TestWorkerOf(t *testing.T) {
	const workers = 4

	t.Run("one key, one worker", func(t *testing.T) {
		for _, key := range []string{"", "player-1", "player-2", "0196c6f2-8a41-7c56-9b3e-5d2f4a1b7c90"} {
			first := workerOf([]byte(key), workers)
			for range 100 {
				if got := workerOf([]byte(key), workers); got != first {
					t.Fatalf("key %q went to worker %d, then to %d", key, first, got)
				}
			}
			if first < 0 || first >= workers {
				t.Errorf("key %q went to worker %d of %d", key, first, workers)
			}
		}
	})
	t.Run("many keys use every worker", func(t *testing.T) {
		used := map[int]int{}
		for i := range 1000 {
			used[workerOf(fmt.Appendf(nil, "player-%d", i), workers)]++
		}
		for worker := range workers {
			// An even spread is 250; a worker that gets a tenth of that
			// is not sharing the load.
			if used[worker] < 25 {
				t.Errorf("worker %d got %d of 1000 keys: %v", worker, used[worker], used)
			}
		}
	})
	t.Run("one worker takes everything", func(t *testing.T) {
		if got := workerOf([]byte("player-1"), 1); got != 0 {
			t.Errorf("worker = %d, want 0", got)
		}
	})
}

// The pauses between attempts grow from the shortest to the longest and are
// each moved by no more than the configured share.
func TestBackoff(t *testing.T) {
	const (
		shortest = 100 * time.Millisecond
		longest  = 10 * time.Second
		jitter   = 0.2
	)
	// What the pauses are before the random share: doubled up to the limit.
	bases := []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		1600 * time.Millisecond, 3200 * time.Millisecond, 6400 * time.Millisecond,
		10 * time.Second, 10 * time.Second, 10 * time.Second,
	}

	sawBelow, sawAbove := false, false
	for range 200 {
		pauses := NewBackoff(shortest, longest, jitter)
		for attempt, base := range bases {
			got := pauses.Pause()
			low := time.Duration(float64(base) * (1 - jitter))
			high := time.Duration(float64(base) * (1 + jitter))
			if got < low || got > high {
				t.Fatalf("pause %d = %s, want between %s and %s", attempt+1, got, low, high)
			}
			sawBelow = sawBelow || got < base
			sawAbove = sawAbove || got > base
		}
	}
	if !sawBelow || !sawAbove {
		t.Errorf("of 2000 pauses none was shorter than its base (%t) or none longer (%t): the pauses are not spread", !sawBelow, !sawAbove)
	}

	t.Run("without jitter", func(t *testing.T) {
		pauses := NewBackoff(shortest, longest, 0)
		for attempt, base := range bases {
			if got := pauses.Pause(); got != base {
				t.Errorf("pause %d = %s, want %s", attempt+1, got, base)
			}
		}
	})
}

// The defaults are the values of DEC-100097.
func TestDefaultConsumerConfig(t *testing.T) {
	cfg := DefaultConsumerConfig()

	durations := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"handler timeout", cfg.HandlerTimeout, 10 * time.Second},
		{"retry min delay", cfg.RetryMinDelay, 100 * time.Millisecond},
		{"retry max delay", cfg.RetryMaxDelay, 10 * time.Second},
		{"commit interval", cfg.CommitInterval, time.Second},
		{"commit timeout", cfg.CommitTimeout, 5 * time.Second},
		{"fetch max wait", cfg.FetchMaxWait, 500 * time.Millisecond},
	}
	for _, d := range durations {
		if d.got != d.want {
			t.Errorf("%s = %s, want %s", d.name, d.got, d.want)
		}
	}
	if cfg.Workers != 4 {
		t.Errorf("workers = %d, want 4", cfg.Workers)
	}
	if cfg.QueueSize != 64 {
		t.Errorf("queue size = %d, want 64", cfg.QueueSize)
	}
	if cfg.RetryJitter != 0.2 {
		t.Errorf("retry jitter = %v, want 0.2", cfg.RetryJitter)
	}
	// DEC-100137: what one fetch brings back, in all and of one partition.
	if cfg.FetchMaxBytes != 256<<10 || cfg.FetchMaxPartitionBytes != 256<<10 {
		t.Errorf("fetch max bytes = %d, of a partition %d, want 256 KiB each", cfg.FetchMaxBytes, cfg.FetchMaxPartitionBytes)
	}

	// The defaults are complete once the service has said where and what.
	cfg.Brokers = []string{"localhost:9092"}
	cfg.Group = "wallet"
	cfg.Topics = []string{"settlement.events"}
	if err := cfg.Validate(); err != nil {
		t.Errorf("the defaults are rejected: %v", err)
	}
}

func TestConsumerConfigValidate(t *testing.T) {
	valid := func() ConsumerConfig {
		cfg := DefaultConsumerConfig()
		cfg.Brokers = []string{"localhost:9092"}
		cfg.Group = "wallet"
		cfg.Topics = []string{"settlement.events"}
		return cfg
	}

	tests := []struct {
		name   string
		change func(cfg *ConsumerConfig)
	}{
		{"no brokers", func(cfg *ConsumerConfig) { cfg.Brokers = nil }},
		{"no group", func(cfg *ConsumerConfig) { cfg.Group = "" }},
		{"no topics", func(cfg *ConsumerConfig) { cfg.Topics = nil }},
		{"no workers", func(cfg *ConsumerConfig) { cfg.Workers = 0 }},
		{"a queue with no room", func(cfg *ConsumerConfig) { cfg.QueueSize = 0 }},
		{"no handler timeout", func(cfg *ConsumerConfig) { cfg.HandlerTimeout = 0 }},
		{"no retry delay", func(cfg *ConsumerConfig) { cfg.RetryMinDelay = 0 }},
		{"the longest delay is shorter than the first", func(cfg *ConsumerConfig) { cfg.RetryMaxDelay = cfg.RetryMinDelay - 1 }},
		{"negative jitter", func(cfg *ConsumerConfig) { cfg.RetryJitter = -0.1 }},
		{"jitter of the whole pause", func(cfg *ConsumerConfig) { cfg.RetryJitter = 1 }},
		{"no commit interval", func(cfg *ConsumerConfig) { cfg.CommitInterval = 0 }},
		{"no commit timeout", func(cfg *ConsumerConfig) { cfg.CommitTimeout = 0 }},
		{"a fetch wait the client refuses", func(cfg *ConsumerConfig) { cfg.FetchMaxWait = time.Millisecond }},
		{"no fetch size", func(cfg *ConsumerConfig) { cfg.FetchMaxBytes = 0 }},
		{"no fetch size of a partition", func(cfg *ConsumerConfig) { cfg.FetchMaxPartitionBytes = 0 }},
		{"a negative fetch size", func(cfg *ConsumerConfig) { cfg.FetchMaxBytes = -1 }},
		{"a partition that may bring back more than a fetch", func(cfg *ConsumerConfig) { cfg.FetchMaxPartitionBytes = cfg.FetchMaxBytes + 1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid()
			tt.change(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Error("Validate accepted the configuration, want an error")
			}
			if _, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), newTestWatchdog(t, io.Discard)); err == nil {
				t.Error("NewConsumer accepted the configuration, want an error")
			}
		})
	}
}

func TestHandleRejectsWhatCannotWork(t *testing.T) {
	newConsumer := func(t *testing.T) *Consumer {
		t.Helper()
		cfg := DefaultConsumerConfig()
		cfg.Brokers = []string{"localhost:9092"}
		cfg.Group = "wallet"
		cfg.Topics = []string{"settlement.events"}
		consumer, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), newTestWatchdog(t, io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		return consumer
	}
	handle := func(context.Context, *wrapperspb.StringValue) error { return nil }

	t.Run("two handlers of one event", func(t *testing.T) {
		consumer := newConsumer(t)
		if err := Handle(consumer, handle); err != nil {
			t.Fatalf("the first handler: %v", err)
		}
		if err := Handle(consumer, handle); err == nil {
			t.Error("Handle accepted a second handler of the same event, want an error")
		}
		// Another event is another matter.
		if err := Handle(consumer, func(context.Context, *wrapperspb.Int64Value) error { return nil }); err != nil {
			t.Errorf("a handler of another event: %v", err)
		}
	})
	t.Run("an interface in place of a message", func(t *testing.T) {
		err := Handle(newConsumer(t), func(context.Context, proto.Message) error { return nil })
		if err == nil {
			t.Error("Handle accepted proto.Message as the event type, want an error")
		}
	})
	t.Run("a handler registered after Run", func(t *testing.T) {
		consumer := newConsumer(t)
		// What Run does first; the consumer connects to nothing here.
		consumer.running.Store(true)
		if err := Handle(consumer, handle); err == nil {
			t.Error("Handle accepted a handler after Run, want an error")
		}
	})
	t.Run("tombstones without a function for them", func(t *testing.T) {
		if err := HandleWithTombstones(newConsumer(t), handle, nil); err == nil {
			t.Error("HandleWithTombstones accepted no function for the tombstones, want an error")
		}
	})
}

// A message without a value is a tombstone: HandleWithTombstones gives it to
// the function of the tombstones. A value of no bytes is not one: it goes to
// the handler as an empty event, and so does every message of Handle, a
// tombstone included.
func TestATombstoneIsAMessageWithoutAValue(t *testing.T) {
	cfg := DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = []string{"localhost:9092"}, "line", []string{"feed.events"}
	tests := []struct {
		name           string
		withTombstones bool
		value          []byte
		wantHandled    int
		wantTombstones int
	}{
		{name: "no value, with tombstones", withTombstones: true, value: nil, wantTombstones: 1},
		{name: "a value of no bytes, with tombstones", withTombstones: true, value: []byte{}, wantHandled: 1},
		{name: "a value, with tombstones", withTombstones: true, value: []byte{0x0a, 0x01, 'a'}, wantHandled: 1},
		{name: "no value, without", value: nil, wantHandled: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			consumer, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), newTestWatchdog(t, io.Discard))
			if err != nil {
				t.Fatal(err)
			}
			var handled, tombstones int
			handle := func(context.Context, *wrapperspb.StringValue) error { handled++; return nil }
			if tt.withTombstones {
				err = HandleWithTombstones(consumer, handle, func(context.Context) error { tombstones++; return nil })
			} else {
				err = Handle(consumer, handle)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := consumer.handlers["google.protobuf.StringValue"](context.Background(), tt.value); err != nil {
				t.Fatal(err)
			}
			if handled != tt.wantHandled || tombstones != tt.wantTombstones {
				t.Errorf("handled %d, tombstones %d; want %d and %d", handled, tombstones, tt.wantHandled, tt.wantTombstones)
			}
		})
	}
}
