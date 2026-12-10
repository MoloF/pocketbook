package kafkax

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The lag of the consumer: kafka_consumer_lag is above zero while the
// handler stands and zero once everything is processed, and its labels name
// no player and no bet.
func TestConsumerLag(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = testTimeout // the messages that stand are not cut off

	const messages = 5
	var records []*kgo.Record
	for seq := 1; seq <= messages; seq++ {
		records = append(records, eventRecord(t, topic, 0, item{"player-1", seq}))
	}
	newWriter(t).write(ctx, t, records...)

	started := make(chan item, messages)
	processed := make(chan item, messages)
	release := make(chan struct{})
	consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		started <- itemOf(e)
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		processed <- itemOf(e)
		return nil
	})
	labels := map[string]string{"topic": topic, "partition": "0"}

	// The handler stands on the first message: nothing is processed, and
	// the partition ends five messages further.
	receive(t, started, "the handler to be called")
	if lag, found := consumer.metric(t, "kafka_consumer_lag", labels); !found || lag != messages {
		t.Errorf("kafka_consumer_lag = %v (served: %t) while the handler stands, want %d", lag, found, messages)
	}

	close(release)
	for range messages {
		receive(t, processed, "the messages to be processed")
	}
	// The metric follows the handler by a moment: it is set after the
	// handler has returned. It is read until it shows the value, as the
	// tests of the service read a gauge of /metrics.
	deadline := time.Now().Add(waitTimeout)
	for {
		lag, found := consumer.metric(t, "kafka_consumer_lag", labels)
		if found && lag == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("kafka_consumer_lag = %v (served: %t) after everything is processed, want 0", lag, found)
		}
		time.Sleep(time.Millisecond)
	}

	families, err := consumer.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			var names []string
			for _, label := range metric.GetLabel() {
				names = append(names, label.GetName())
			}
			slices.Sort(names)
			allowed := []string{"group", "partition", "topic"}
			if family.GetName() == "dlq_messages_total" {
				allowed = []string{"group", "topic"}
			}
			if !slices.Equal(names, allowed) {
				t.Errorf("the labels of %s are %v, want %v", family.GetName(), names, allowed)
			}
		}
	}

	// A partition the consumer no longer holds is not its to report.
	consumer.stop(t)
	if lag, found := consumer.metric(t, "kafka_consumer_lag", labels); found {
		t.Errorf("kafka_consumer_lag = %v after the consumer has stopped, want no series", lag)
	}
}

// The arithmetic of the lag, without a broker: the distance from the first
// unprocessed message to the end of the partition as the last fetch saw it.
func TestReportLag(t *testing.T) {
	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.Group = "wallet"
	cfg.Topics = []string{"settlement.events"}
	consumer, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), newTestWatchdog(t, io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(consumer.Collectors()...)
	lag := func() (float64, bool) {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if family.GetName() == "kafka_consumer_lag" {
				return family.GetMetric()[0].GetGauge().GetValue(), true
			}
		}
		return 0, false
	}
	p := &partition{topic: "settlement.events", number: 7, committed: -1}

	steps := []struct {
		name string
		do   func()
		want float64
		// wantNone: no series yet.
		wantNone bool
	}{
		{name: "nothing seen", do: func() {}, wantNone: true},
		{name: "three taken of ten", do: func() {
			p.offsets.take(0, 0)
			p.offsets.take(1, 0)
			p.offsets.take(2, 0)
			p.highWatermark = 10
		}, want: 10},
		{name: "the later two are processed first", do: func() { p.offsets.finish(2); p.offsets.finish(1) }, want: 10},
		{name: "the first is processed", do: func() { p.offsets.finish(0) }, want: 7},
		{name: "the rest is taken and processed", do: func() {
			for offset := int64(3); offset < 10; offset++ {
				p.offsets.take(offset, 0)
				p.offsets.finish(offset)
			}
		}, want: 0},
		// A fetch that came before the last messages were written.
		{name: "the end of the partition is behind the position", do: func() { p.highWatermark = 8 }, want: 0},
	}
	for _, step := range steps {
		step.do()
		consumer.reportLag(p)
		got, found := lag()
		if step.wantNone {
			if found {
				t.Errorf("%s: kafka_consumer_lag = %v, want no series", step.name, got)
			}
			continue
		}
		if !found || got != step.want {
			t.Errorf("%s: kafka_consumer_lag = %v (served: %t), want %v", step.name, got, found, step.want)
		}
	}
}

// The trace does not break in Kafka: the handler works under the trace of
// the code that sent the event.
func TestTraceReachesTheHandler(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	sent := item{"player-1", 1}

	sendCtx, traceID := contextWithTrace(ctx, t)
	confirmed, err := newTestProducer(t).Send(sendCtx, []Message{
		{Topic: topic, Key: sent.key, EventType: stringEvent, Payload: event(t, sent)},
	})
	if err != nil || confirmed != 1 {
		t.Fatalf("Send = %d, %v; want 1, nil", confirmed, err)
	}

	received := make(chan trace.SpanContext, 1)
	consumer := start(t, testConfig(t, topic), func(ctx context.Context, e *wrapperspb.StringValue) error {
		if got := itemOf(e); got != sent {
			t.Errorf("the handler got %s, want %s", got, sent)
		}
		received <- trace.SpanContextFromContext(ctx)
		return nil
	})
	spanContext := receive(t, received, "the handler to be called")
	consumer.stop(t)

	if got := spanContext.TraceID().String(); got != traceID {
		t.Errorf("the handler works under the trace %s, the event was sent under %s", got, traceID)
	}
	if !spanContext.IsRemote() {
		t.Error("the span of the sender is not marked as the span of another process")
	}
}
