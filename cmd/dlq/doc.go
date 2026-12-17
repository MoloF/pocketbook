// Command dlq lists a dead-letter topic's messages and sends them back to
// their topic once what made them fail is fixed:
//
//	dlq list -topic feed.results.dlq [-brokers localhost:9092] [-timeout 30s]
//	dlq replay -topic feed.results.dlq -partition 3 -offset 17
//	dlq replay -topic feed.results.dlq -all
//
// list prints one line per message, without its body: its place in the
// dead-letter topic, key, event type, the group it failed in and why.
// replay sends the message at a partition and offset, or every message,
// back to the topic it came from, and prints what it sent. Every group of
// that topic reads a replayed message and drops what it has processed
// before; a topic compacted by key is refused.
//
// The exit code is 0 when the command did what it was asked, 1 when it
// failed, with one line that says why, and 2 when it was called wrongly.
//
// Operator command (MEC-KAFKA).
package main
