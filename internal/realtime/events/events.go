// Package events reads the Kafka topics realtime-service follows, each reader
// in a consumer group of its own that commits nothing: line.odds into the
// line's copy and its subscribers, bet.events and wallet.events to the
// players they are for. It is the transport layer for events: a record
// becomes a hub call, and one the service cannot use is skipped and counted,
// with no dead-letter topic, which every instance would write again.
//
// The readers are written in MEC-KAFKA and MEC-REALTIME.
package events

import (
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// Config is where the readers read and how long they have to leave their
// groups at the stop.
type Config struct {
	Brokers []string
	// SASL is the account the readers sign in with; none speaks PLAINTEXT.
	SASL kafkax.SASL
	// LineTopic is line.odds; BetTopic and WalletTopic are bet.events and
	// wallet.events.
	LineTopic, BetTopic, WalletTopic string
	// LeaveWithin is a stopping reader's time to leave its group, at most
	// LeaveTimeout.
	LeaveWithin time.Duration
}

// LeaveTimeout is the longest a stopping reader tries to leave its group:
// with Kafka away, a stop takes this time and no more.
const LeaveTimeout = 5 * time.Second

// The loops the watchdog watches: a line fetch while the line is read back,
// then each line message applied and sent to the subscribers, and a fetch of
// personal events.
const (
	watchdogRestore = "realtime-restore"
	watchdogHub     = "realtime-hub"
	watchdogEvents  = "realtime-events"
	// restoreTurnTimeout and eventsTurnTimeout are the time one fetch has,
	// hubTurnTimeout the time one message has. Nothing in them waits for a
	// client or for Kafka.
	restoreTurnTimeout = 10 * time.Second
	eventsTurnTimeout  = 10 * time.Second
	hubTurnTimeout     = time.Second
)

// The reasons a message is skipped with, the reason label of
// realtime_messages_skipped_total.
const (
	reasonNoEventType = "no_event_type"
	reasonUndecodable = "undecodable"
	reasonInvalid     = "invalid"
)

// NewSkippedCounter returns realtime_messages_skipped_total, which both
// readers count on.
func NewSkippedCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "realtime_messages_skipped_total",
		Help: "Messages of Kafka the service could not use and passed by, by topic and reason: no_event_type, undecodable, invalid.",
	}, []string{"topic", "reason"})
}

// skipMessage counts a message passed by and writes one line about it: where
// it was and why, and nothing of its body, which may carry amounts.
func skipMessage(skipped *prometheus.CounterVec, logger *slog.Logger, record *kgo.Record, reason string, err error) {
	skipped.WithLabelValues(record.Topic, reason).Inc()
	logger.Error("kafka message skipped",
		"topic", record.Topic, "partition", record.Partition, "offset", record.Offset,
		"event_type", kafkax.Header(record, kafkax.HeaderEventType), "reason", reason, "error", err.Error())
}
