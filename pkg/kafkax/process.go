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

// process brings one record to its end: its handler has succeeded, it has
// no handler, or it is in the dead-letter topic. Whatever fails on the way
// is retried after a growing pause, without limit, while the key's later
// records wait in the queue behind it.
//
// It returns false only when ctx is done, which means the partition is given
// up: the record is left as it is, for the partition's next reader.
func (c *Consumer) process(ctx context.Context, record *kgo.Record) bool {
	eventType := Header(record, HeaderEventType)
	handle, hasHandler := c.handlers[eventType]
	if eventType != "" && !hasHandler {
		// An event this consumer does not know: not an error.
		return true
	}
	// A log line written with ctx carries the sender's trace_id.
	ctx = obs.ContextWithTraceParent(ctx, Header(record, HeaderTraceParent))

	// Set once the record is known to be one that cannot be processed; from
	// then on only the dead-letter write is tried.
	deadLetterReason := ""
	if eventType == "" {
		// Nothing says what the bytes are: no handler can be chosen.
		deadLetterReason = "the message has no " + HeaderEventType + " header"
	}

	pauses := NewBackoff(c.cfg.RetryMinDelay, c.cfg.RetryMaxDelay, c.cfg.RetryJitter)
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		var err error
		deadLetterReason, err = c.tryOnce(ctx, handle, record, eventType, deadLetterReason)
		if err == nil {
			return true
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
		if !pauses.Wait(ctx) {
			return false
		}
	}
}

// tryOnce runs the handler once or, for a record known to be dead, the
// dead-letter write. A permanent handler error turns into the reason it
// returns, and the write follows at once.
func (c *Consumer) tryOnce(ctx context.Context, handle handler, record *kgo.Record, eventType, deadLetterReason string) (string, error) {
	if deadLetterReason != "" {
		return deadLetterReason, c.deadLetter(ctx, record, eventType, deadLetterReason)
	}
	err := c.attempt(ctx, handle, record)
	// A permanent error without text gives no reason to file, so it is retried.
	if err == nil || !isPermanent(err) || err.Error() == "" {
		return "", err
	}
	return err.Error(), c.deadLetter(ctx, record, eventType, err.Error())
}

// attempt calls the handler once, with HandlerTimeout to finish in. A
// handler that panics has failed like one that returned an error: the
// message is retried, and the process goes on with every other partition.
func (c *Consumer) attempt(ctx context.Context, handle handler, record *kgo.Record) (err error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	defer cancel()

	// The watchdog reports a handler still running after its time: one that
	// ignores its context.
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

// deadLetterTimeout bounds one dead-letter write, the wait for the writing
// turn included.
//
// It is not HandlerTimeout, which a service may set short: a write cut off
// with its request on the way is retried and lands twice, and every message
// in a dead-letter topic is an alert. So the write gets the time a send to
// Kafka needs, the relay iteration's ten seconds, and a copy is left to the
// one case nothing helps: a lost broker answer.
const deadLetterTimeout = 10 * time.Second

// deadLetter writes the record to its topic's dead-letter topic with the
// key, value and headers it came with, and four more: the reason, the group,
// and the partition and offset it came from. A record the write failed for
// is not lost: the caller tries again.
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

// deadLetterWriter returns the consumer client's dead-letter write.
//
// One write works at a time, whichever worker makes it: a write waits until
// the client has nothing left to send and takes out what is left when its
// time is up, so two writes at once would wait for, and fail, each other's
// record. A worker waits for its turn no longer than its ctx: one whose
// partition is revoked does not stand behind another worker's write.
func deadLetterWriter(client *kgo.Client) func(ctx context.Context, record *kgo.Record) error {
	writing := NewTurns(1)
	return func(ctx context.Context, record *kgo.Record) error {
		if err := writing.take(ctx); err != nil {
			return err
		}
		defer writing.give()
		_, err := produce(ctx, client, []*kgo.Record{record})
		return err
	}
}

// Header returns the value of the record's first header named name, "" when
// it has none.
func Header(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
