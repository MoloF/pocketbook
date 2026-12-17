// Package kafkax is how the services talk to Kafka: a producer that writes
// events, a consumer that hands them to typed handlers, and a reader that
// reads topics in a group of its own and commits nothing.
//
// The producer is idempotent and waits for all in-sync replicas. The
// consumer keeps the order of the messages of one key while it works on
// many keys at once, stops reading a partition its workers cannot keep up
// with, and commits an offset only when everything before it is processed.
// A message is processed at least once: after a restart or a rebalance the
// messages past the last commit come again, and a handler has to tell a
// repeated one, which is what the inbox is for.
//
// The consumer shares the partitions of a group among the instances of a
// service. The reader gives every instance every partition: a copy of a
// topic built anew at each start, or the events written from the start on.
//
// None of them knows the domains: an event is a protobuf message, a key and
// the headers below.
//
// # A known limit
//
// The consumer remembers every record of a partition it has taken until
// everything before that record is processed: that window is what a commit
// may not pass. The queues of the workers bound it for as long as the keys
// of the partition are spread over the workers, because a full queue stops
// the reading of the partition.
//
// One case is not bounded. A record that is tried again without end holds
// its worker. If no other record of the partition goes to that worker, its
// queue never fills and the reading never stops: the other workers go on,
// and every record they finish stays in the window behind the one that
// hangs, 16 bytes a record, while no commit moves. The metric
// kafka_consumer_lag of the partition shows it: the lag is counted from the
// first record that is not processed, so it grows with every message
// written to the partition.
package kafkax

import "errors"

// Headers of a message.
const (
	// HeaderEventType carries the full name of the protobuf message in the
	// value, such as pocketbook.bet.v1.BetAccepted: the bytes of an event do
	// not say which event they are.
	HeaderEventType = "event-type"
	// HeaderTraceParent carries the trace the event belongs to, in the W3C
	// form.
	HeaderTraceParent = "traceparent"
	// HeaderDLQReason is added to a message on its way to a dead-letter
	// topic and says why it could not be processed.
	HeaderDLQReason = "dlq-reason"
	// HeaderDLQGroup, HeaderDLQPartition and HeaderDLQOffset are added with
	// it: the consumer group the message failed in, and where it lay in its
	// topic, the partition and the offset in decimal. Every group of the
	// topic reads a message that is replayed; the group named here is the
	// one that has not processed it.
	HeaderDLQGroup     = "dlq-group"
	HeaderDLQPartition = "dlq-partition"
	HeaderDLQOffset    = "dlq-offset"
	// HeaderDLQReplayedFrom is added to a message Replay sends back to its
	// topic: the dead-letter topic, the partition and the offset it was
	// taken from, as "feed.results.dlq/3/17".
	HeaderDLQReplayedFrom = "dlq-replayed-from"
)

// dlqHeaderPrefix starts the name of every header a message gets on its way
// into a dead-letter topic and back. Replay takes them all off before it adds
// its own, so a message replayed twice carries one dlq-replayed-from.
const dlqHeaderPrefix = "dlq-"

// DLQSuffix follows the name of a topic in the name of its dead-letter
// topic: bet.events and bet.events.dlq.
const DLQSuffix = ".dlq"

// Permanent marks err as one that no later attempt can fix: the message
// breaks an invariant, or names something that will never exist. The
// consumer sends such a message to the dead-letter topic of its topic and
// goes on. Every other error of a handler counts as temporary, and the
// message is tried again in place until it succeeds.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func isPermanent(err error) bool {
	var permanent *permanentError
	return errors.As(err, &permanent)
}
