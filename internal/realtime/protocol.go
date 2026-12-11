package realtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
)

// The protocol of a connection (MEC-REALTIME): the client sends three
// commands, every message is one JSON object in one text frame.

// The commands of a client.
const (
	opSubscribe   = "subscribe"
	opUnsubscribe = "unsubscribe"
	opPing        = "ping"
)

// The topics. event:<id> carries every market of an event, market:<id> one
// market, live the events of the line with a market open or suspended.
const (
	topicLive     = "live"
	eventPrefix   = "event:"
	marketPrefix  = "market:"
	maxTopicIDLen = 64
)

// The codes of the message error. The connection stays open and the command
// changes nothing.
const (
	codeTooManyTopics = "TOO_MANY_TOPICS"
	codeBadTopic      = "BAD_TOPIC"
)

// command is a message of a client.
type command struct {
	// ID is the number the answer to the command carries. subscribe and
	// unsubscribe have one; ping may.
	ID     *int64   `json:"id"`
	Op     string   `json:"op"`
	Topics []string `json:"topics"`
}

// errBadCommand is anything a client sends that is not one of its three
// commands: the connection is closed with 1008.
var errBadCommand = errors.New("not a command")

// parseCommand reads one command. A field it does not know, a value of the
// wrong type, a second value after the object or an op that is none of the
// three is errBadCommand.
func parseCommand(data []byte) (command, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var c command
	if err := decoder.Decode(&c); err != nil {
		return command{}, fmt.Errorf("%w: %w", errBadCommand, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return command{}, fmt.Errorf("%w: more than one JSON value", errBadCommand)
	}
	switch c.Op {
	case opSubscribe, opUnsubscribe:
		if c.ID == nil {
			return command{}, fmt.Errorf("%w: %s without id", errBadCommand, c.Op)
		}
	case opPing:
		if len(c.Topics) > 0 {
			return command{}, fmt.Errorf("%w: ping with topics", errBadCommand)
		}
	default:
		return command{}, fmt.Errorf("%w: unknown op %q", errBadCommand, c.Op)
	}
	return c, nil
}

// validTopic tells whether a client may name the topic.
func validTopic(topic string) bool {
	if topic == topicLive {
		return true
	}
	for _, prefix := range []string{eventPrefix, marketPrefix} {
		if id, found := strings.CutPrefix(topic, prefix); found {
			return validID(id)
		}
	}
	return false
}

// validID accepts what an identifier of the line is: a UUID in the stand,
// and in any case letters, digits, '-' and '_', at most maxTopicIDLen.
func validID(id string) bool {
	if id == "" || len(id) > maxTopicIDLen {
		return false
	}
	for _, r := range id {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		digit := r >= '0' && r <= '9'
		if !letter && !digit && r != '-' && r != '_' {
			return false
		}
	}
	return true
}

// The messages of the server. The fields are in the order MEC-REALTIME
// writes them.

type replyMessage struct {
	ID   *int64 `json:"id,omitempty"`
	Type string `json:"type"`
	Code string `json:"code,omitempty"`
}

type topicMessage struct {
	Type  string `json:"type"`
	Topic string `json:"topic"`
	Seq   int64  `json:"seq"`
	Data  any    `json:"data"`
}

type eventMessage struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

func encode(message any) []byte {
	data, err := json.Marshal(message)
	if err != nil {
		// Every message is made of strings and numbers the service built
		// itself: a failure is a bug, not a state to run on in.
		panic(fmt.Sprintf("realtime: encode a message: %v", err))
	}
	return data
}

func ackFrame(id int64) []byte {
	return encode(replyMessage{ID: &id, Type: "ack"})
}

func pongFrame(id *int64) []byte {
	return encode(replyMessage{ID: id, Type: "pong"})
}

func errorFrame(id int64, code string) []byte {
	return encode(replyMessage{ID: &id, Type: "error", Code: code})
}

func snapshotFrame(topic string, seq int64, data any) []byte {
	return encode(topicMessage{Type: "snapshot", Topic: topic, Seq: seq, Data: data})
}

func deltaFrame(topic string, seq int64, data any) []byte {
	return encode(topicMessage{Type: "delta", Topic: topic, Seq: seq, Data: data})
}

func eventFrame(data any) []byte {
	return encode(eventMessage{Type: "event", Data: data})
}

// selectionView is a selection as a client sees it. A delta carries the
// whole state of each selection it names, with its version, so a delta
// that replaced an older one in the queue of a client loses nothing; a
// selection that left the line comes as removed.
type selectionView struct {
	SelectionID string `json:"selection_id"`
	MarketID    string `json:"market_id,omitempty"`
	Odds        string `json:"odds,omitempty"`
	Status      string `json:"status,omitempty"`
	Version     int64  `json:"version,omitempty"`
	Removed     bool   `json:"removed,omitempty"`
}

// The data of a snapshot of each kind of topic.

type eventSnapshot struct {
	EventID string           `json:"event_id"`
	Markets []marketSnapshot `json:"markets"`
}

type marketSnapshot struct {
	MarketID   string          `json:"market_id"`
	Selections []selectionView `json:"selections"`
}

type liveSnapshot struct {
	Events []string `json:"events"`
}

// The data of a delta: the selections that changed, or the events that came
// into or left the topic live.

type selectionsDelta struct {
	Selections []selectionView `json:"selections"`
}

type liveDelta struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

// The data of a personal event: the status of a bet, or a balance.

type betEvent struct {
	Kind   string `json:"kind"`
	BetID  string `json:"bet_id"`
	Status string `json:"status"`
}

type balanceEvent struct {
	Kind      string `json:"kind"`
	Currency  string `json:"currency"`
	Available string `json:"available"`
	Held      string `json:"held"`
	Version   int64  `json:"version"`
}

// statusName is the status of a market as a client reads it.
func statusName(status linev1.MarketStatus) string {
	switch status {
	case linev1.MarketStatus_MARKET_STATUS_OPEN:
		return "open"
	case linev1.MarketStatus_MARKET_STATUS_SUSPENDED:
		return "suspended"
	case linev1.MarketStatus_MARKET_STATUS_CLOSED:
		return "closed"
	default:
		return ""
	}
}
