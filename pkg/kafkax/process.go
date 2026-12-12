package kafkax

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// process brings one record to its end: its handler has succeeded, or there
// is no handler for it, or the record is in the dead-letter topic. Whatever
// fails on the way is tried again after a growing pause, with no limit: the
// later records of the same key wait in the queue behind it.
//
// It returns false only when ctx is done, which means the partition is given
// up: the record is then left as it is, for the next reader of the
// partition.
func (c *Consumer) process(ctx context.Context, record *kgo.Record) bool {
	eventType := header(record, HeaderEventType)
	handle, hasHandler := c.handlers[eventType]
	if eventType != "" && !hasHandler {
		// An event this consumer does not know: not an error.
		return true
	}
	// A log line written with ctx carries the trace_id of the sender.
	ctx = obs.ContextWithTraceParent(ctx, header(record, HeaderTraceParent))

	// Set once the record is known to be one that cannot be processed.
	// From then on only the write to the dead-letter topic is tried.
	deadLetterReason := ""
	if eventType == "" {
		// Nothing says what the bytes are: no handler can be chosen.
		deadLetterReason = "the message has no " + HeaderEventType + " header"
	}

	pauses := newBackoff(c.cfg.RetryMinDelay, c.cfg.RetryMaxDelay, c.cfg.RetryJitter)
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}

		var err error
		if deadLetterReason == "" {
			err = c.attempt(ctx, handle, record)
			if err == nil {
				return true
			}
			if isPermanent(err) {
				deadLetterReason = err.Error()
			}
		}
		if deadLetterReason != "" {
			err = c.deadLetter(ctx, record, eventType, deadLetterReason)
			if err == nil {
				return true
			}
		}

		if ctx.Err() != nil {
			// The attempt was cut off because the partition is given up,
			// not because the message is at fault.
			return false
		}
		c.logger.WarnContext(ctx, "kafka message not processed, it is tried again",
			"group", c.cfg.Group,
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
			"event_type", eventType,
			"attempt", attempt,
			"error", err.Error(),
		)
		if !sleep(ctx, pauses.pause()) {
			return false
		}
	}
}

// attempt calls the handler once, with HandlerTimeout to finish in. A
// handler that panics has failed like one that returned an error: the
// message is tried again, and the process, with every other partition it
// serves, goes on.
func (c *Consumer) attempt(ctx context.Context, handle handler, record *kgo.Record) (err error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	defer cancel()

	// The watchdog reports a handler that is still running after its time:
	// one that does not return when its context is done.
	end := c.watchdog.Begin(watchdogLoop, c.cfg.HandlerTimeout)
	defer end()

	defer func() {
		if panicValue := recover(); panicValue != nil {
			c.logger.ErrorContext(ctx, "kafka handler panicked",
				"group", c.cfg.Group,
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"panic", fmt.Sprint(panicValue),
				"stack", string(debug.Stack()),
			)
			err = fmt.Errorf("handler panicked: %v", panicValue)
		}
	}()
	return handle(ctx, record.Value)
}

// deadLetterTimeout is the time one write to a dead-letter topic has, the
// wait for the turn of the worker included.
//
// It is not HandlerTimeout. That one is the time of an attempt of a handler,
// and a service may set it short; a write to Kafka that is cut off while its
// request is on the way is tried again and lands in the topic a second
// time. In a dead-letter topic every message is an alert, so the write gets
// the time a send to Kafka needs, the ten seconds an iteration of the relay
// has, and a copy is left to the case that cannot be helped: an answer of
// the broker that was lost.
const deadLetterTimeout = 10 * time.Second

// deadLetter writes the record to the dead-letter topic of its topic, with
// its key, its value and its headers as they came, and four more: the
// reason, the group, and the partition and the offset it came from. A
// record that could not be written there is not lost: the caller tries
// again.
func (c *Consumer) deadLetter(ctx context.Context, record *kgo.Record, eventType, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, deadLetterTimeout)
	defer cancel()

	deadLetter := &kgo.Record{
		Topic: record.Topic + DLQSuffix,
		Key:   record.Key,
		Value: record.Value,
		Headers: append(slices.Clone(record.Headers),
			kgo.RecordHeader{Key: HeaderDLQReason, Value: []byte(reason)},
			kgo.RecordHeader{Key: HeaderDLQGroup, Value: []byte(c.cfg.Group)},
			kgo.RecordHeader{Key: HeaderDLQPartition, Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
			kgo.RecordHeader{Key: HeaderDLQOffset, Value: []byte(strconv.FormatInt(record.Offset, 10))},
		),
	}
	if err := c.sendToDLQ(ctx, deadLetter); err != nil {
		return fmt.Errorf("write to %s: %w", deadLetter.Topic, err)
	}

	c.deadLetters.WithLabelValues(record.Topic).Inc()
	c.logger.ErrorContext(ctx, "kafka message sent to the dead-letter topic",
		"group", c.cfg.Group,
		"topic", record.Topic,
		"partition", record.Partition,
		"offset", record.Offset,
		"event_type", eventType,
		"reason", reason,
	)
	return nil
}

// deadLetterWriter returns the function that writes one record to a
// dead-letter topic with the client of the consumer.
//
// One write works at a time, whichever worker makes it: a write waits for
// the client to have nothing left to send, and takes out of the client what
// is left when its time is up. Two writes at once would wait for, and fail,
// each other's record. A worker waits for its turn no longer than its ctx
// lets it: one whose partition is taken away does not stand behind the
// write of another worker.
func deadLetterWriter(client *kgo.Client) func(ctx context.Context, record *kgo.Record) error {
	writing := newTurn()
	return func(ctx context.Context, record *kgo.Record) error {
		if err := writing.take(ctx); err != nil {
			return err
		}
		defer writing.give()
		_, err := produce(ctx, client, []*kgo.Record{record})
		return err
	}
}

// header returns the value of the first header of the record with the given
// name, "" when the record has none.
func header(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
